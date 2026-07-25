// Package engine translates Spanner SQL/Mutations/Reads onto SQLite.
package engine

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"

	"cloud.google.com/go/spanner/apiv1/spannerpb"
	structpb "google.golang.org/protobuf/types/known/structpb"

	"mini-spanner/internal/schema"
	"mini-spanner/internal/spannertype"
	"mini-spanner/internal/store"
)

// Field describes one result column.
type Field struct {
	Name string
	Type *spannerpb.Type
}

// Result is the outcome of executing a query.
type Result struct {
	Fields  []*Field
	Rows    [][]*structpb.Value
	Affected int64
}

// ParamValue carries a typed parameter for execution.
type ParamValue struct {
	Value *structpb.Value
	Type  *spannerpb.Type
}

// ExecuteSQL runs a single SQL statement within the given SQLite transaction.
func ExecuteSQL(ctx context.Context, d *store.Database, tx *sql.Tx, query string, params map[string]ParamValue) (*Result, error) {
	query = rewriteChangeStreamTVF(query)
	query = rewriteGraphTable(query, d)
	q, args, err := rewriteParams(query, params)
	if err != nil {
		return nil, err
	}
	trimmed := strings.TrimSpace(query)
	upper := strings.ToUpper(trimmed)
	switch {
	case strings.HasPrefix(upper, "SELECT"), strings.HasPrefix(upper, "WITH"),
		strings.HasPrefix(upper, "SHOW"), strings.HasPrefix(upper, "EXPLAIN"),
		strings.HasPrefix(upper, "("):
		return executeQuery(ctx, d, tx, q, args)
	case strings.HasPrefix(upper, "INSERT"), strings.HasPrefix(upper, "UPDATE"),
		strings.HasPrefix(upper, "DELETE"):
		return executeDml(ctx, d, tx, q, args)
	default:
		// Fall back to exec.
		res, err := tx.ExecContext(ctx, q, args...)
		if err != nil {
			return nil, err
		}
		aff, _ := res.RowsAffected()
		return &Result{Affected: aff}, nil
	}
}

// rewriteParams converts Spanner @name placeholders to SQLite :name and builds
// the ordered argument list (sql.Named).
func rewriteParams(q string, params map[string]ParamValue) (string, []any, error) {
	var out strings.Builder
	var args []any
	i := 0
	for i < len(q) {
		c := q[i]
		// skip string literals.
		if c == '\'' {
			out.WriteByte(c)
			i++
			for i < len(q) {
				out.WriteByte(q[i])
				if q[i] == '\'' {
					if i+1 < len(q) && q[i+1] == '\'' {
						out.WriteByte(q[i+1])
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
			continue
		}
		// skip line comment.
		if c == '-' && i+1 < len(q) && q[i+1] == '-' {
			for i < len(q) && q[i] != '\n' {
				out.WriteByte(q[i])
				i++
			}
			continue
		}
		// skip block comment.
		if c == '/' && i+1 < len(q) && q[i+1] == '*' {
			out.WriteByte(c)
			out.WriteByte(q[i+1])
			i += 2
			for i+1 < len(q) && !(q[i] == '*' && q[i+1] == '/') {
				out.WriteByte(q[i])
				i++
			}
			if i+1 < len(q) {
				out.WriteByte(q[i])
				out.WriteByte(q[i+1])
				i += 2
			}
			continue
		}
		// @param
		if c == '@' {
			i++
			start := i
			for i < len(q) && isIdent(rune(q[i])) {
				i++
			}
			name := q[start:i]
			pv, ok := params[name]
			if !ok {
				return "", nil, fmt.Errorf("missing parameter @%s", name)
			}
			v, err := spannertype.EncodeValue(pv.Value, pv.Type)
			if err != nil {
				return "", nil, err
			}
			out.WriteString(":" + name)
			args = append(args, sql.Named(name, v))
			continue
		}
		out.WriteByte(c)
		i++
	}
	return out.String(), args, nil
}

func isIdent(r rune) bool {
	return r == '_' || (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9')
}

func executeQuery(ctx context.Context, d *store.Database, tx *sql.Tx, q string, args []any) (*Result, error) {
	rows, err := tx.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	colTypes, err := rows.ColumnTypes()
	if err != nil {
		return nil, err
	}
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	result := &Result{Fields: make([]*Field, 0, len(cols))}
	for idx, c := range cols {
		t := inferType(d, c, colTypes[idx])
		result.Fields = append(result.Fields, &Field{Name: c, Type: t})
	}
	for rows.Next() {
		rawVals := make([]any, len(cols))
		holders := make([]any, len(cols))
		for i := range rawVals {
			holders[i] = &rawVals[i]
		}
		if err := rows.Scan(holders...); err != nil {
			return nil, err
		}
		// Expression columns (COUNT, SUM, ...) fall back to STRING; refine the
		// field type from the concrete Go value so clients decode correctly.
		for i, rv := range rawVals {
			if shouldRefineType(result.Fields[i].Type, rv) {
				result.Fields[i].Type = typeFromValue(rv)
			}
		}
		row := make([]*structpb.Value, len(cols))
		for i, rv := range rawVals {
			v, err := decodeRaw(rv, result.Fields[i].Type)
			if err != nil {
				return nil, err
			}
			row[i] = v
		}
		result.Rows = append(result.Rows, row)
	}
	return result, rows.Err()
}

// shouldRefineType reports whether a STRING-typed field should be replaced with
// a type inferred from the actual Go value (used for expression results).
func shouldRefineType(t *spannerpb.Type, rv any) bool {
	if t == nil {
		return true
	}
	if t.Code != spannerpb.TypeCode_STRING {
		return false
	}
	switch rv.(type) {
	case int64, float64, bool:
		return true
	}
	return false
}

// typeFromValue maps a Go value to a Spanner scalar type.
func typeFromValue(rv any) *spannerpb.Type {
	switch rv.(type) {
	case int64, int:
		return spannertype.TypeFromCode(spannerpb.TypeCode_INT64)
	case float64:
		return spannertype.TypeFromCode(spannerpb.TypeCode_FLOAT64)
	case bool:
		return spannertype.TypeFromCode(spannerpb.TypeCode_BOOL)
	case []byte:
		return spannertype.TypeFromCode(spannerpb.TypeCode_BYTES)
	}
	return spannertype.TypeFromCode(spannerpb.TypeCode_STRING)
}

// inferType tries to resolve a column's Spanner type from the schema; falls back
// to the SQLite declared type.
func inferType(d *store.Database, colName string, ct *sql.ColumnType) *spannerpb.Type {
	if d != nil {
		for _, t := range d.Schema().Tables {
			if c := t.ColumnByName(colName); c != nil {
				return c.Type
			}
		}
	}
	if ct != nil {
		switch strings.ToLower(ct.DatabaseTypeName()) {
		case "integer", "int", "bigint":
			return spannertype.TypeFromCode(spannerpb.TypeCode_INT64)
		case "real", "float", "double":
			return spannertype.TypeFromCode(spannerpb.TypeCode_FLOAT64)
		case "blob":
			return spannertype.TypeFromCode(spannerpb.TypeCode_BYTES)
		}
	}
	return spannertype.TypeFromCode(spannerpb.TypeCode_STRING)
}

func decodeRaw(rv any, t *spannerpb.Type) (*structpb.Value, error) {
	if rv == nil {
		return &structpb.Value{Kind: &structpb.Value_NullValue{}}, nil
	}
	// Expression columns (COUNT(*), SUM(...), etc.) often fall back to STRING
	// because SQLite reports no declared type. Decode them by their concrete
	// Go type so clients still get correct INT64/FLOAT64/BOOL values.
	if t == nil || t.Code == spannerpb.TypeCode_STRING {
		switch x := rv.(type) {
		case int64:
			return spannertype.DecodeValue(x, spannertype.TypeFromCode(spannerpb.TypeCode_INT64))
		case int:
			return spannertype.DecodeValue(int64(x), spannertype.TypeFromCode(spannerpb.TypeCode_INT64))
		case float64:
			return spannertype.DecodeValue(x, spannertype.TypeFromCode(spannerpb.TypeCode_FLOAT64))
		case bool:
			return spannertype.DecodeValue(x, spannertype.TypeFromCode(spannerpb.TypeCode_BOOL))
		}
	}
	return spannertype.DecodeValue(toDriverValue(rv), t)
}

func toDriverValue(v any) any {
	switch x := v.(type) {
	case []byte:
		return x
	default:
		return v
	}
}

func executeDml(ctx context.Context, d *store.Database, tx *sql.Tx, q string, args []any) (*Result, error) {
	res, err := tx.ExecContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	aff, _ := res.RowsAffected()
	return &Result{Affected: aff}, nil
}

// ---------------- Mutations ----------------

// ApplyMutations applies a list of mutations within the given SQLite tx.
func ApplyMutations(ctx context.Context, d *store.Database, tx *sql.Tx, mutations []*spannerpb.Mutation) (int64, error) {
	var total int64
	for _, m := range mutations {
		aff, err := applyOneMutation(ctx, d, tx, m)
		if err != nil {
			return total, err
		}
		total += aff
	}
	return total, nil
}

func applyOneMutation(ctx context.Context, d *store.Database, tx *sql.Tx, m *spannerpb.Mutation) (int64, error) {
	switch op := m.Operation.(type) {
	case *spannerpb.Mutation_Insert:
		return doWrite(ctx, d, tx, op.Insert.Table, op.Insert.Columns, op.Insert.Values, "INSERT")
	case *spannerpb.Mutation_Update:
		return doWrite(ctx, d, tx, op.Update.Table, op.Update.Columns, op.Update.Values, "UPDATE")
	case *spannerpb.Mutation_InsertOrUpdate:
		return doWrite(ctx, d, tx, op.InsertOrUpdate.Table, op.InsertOrUpdate.Columns, op.InsertOrUpdate.Values, "UPSERT")
	case *spannerpb.Mutation_Replace:
		return doWrite(ctx, d, tx, op.Replace.Table, op.Replace.Columns, op.Replace.Values, "REPLACE")
	case *spannerpb.Mutation_Delete_:
		return doDelete(ctx, d, tx, op.Delete.Table, op.Delete.KeySet)
	default:
		return 0, fmt.Errorf("unsupported mutation operation")
	}
}

func doWrite(ctx context.Context, d *store.Database, tx *sql.Tx, table string, cols []string, rows []*structpb.ListValue, mode string) (int64, error) {
	t := d.Schema().FindTable(table)
	if t == nil {
		return 0, fmt.Errorf("unknown table %s", table)
	}
	var total int64
	for _, lv := range rows {
		if len(lv.Values) != len(cols) {
			return total, fmt.Errorf("column/value count mismatch for %s", table)
		}
		args := make([]any, len(cols))
		for i, c := range cols {
			col := t.ColumnByName(c)
			var ty *spannerpb.Type
			if col != nil {
				ty = col.Type
			}
			v, err := spannertype.EncodeValue(lv.Values[i], ty)
			if err != nil {
				return total, err
			}
			args[i] = v
		}
		placeholders := make([]string, len(cols))
		for i := range placeholders {
			placeholders[i] = "?"
		}
		quotedCols := make([]string, len(cols))
		for i, c := range cols {
			quotedCols[i] = fmt.Sprintf("%q", c)
		}
		var q string
		switch mode {
		case "INSERT":
			q = fmt.Sprintf(`INSERT INTO %q (%s) VALUES (%s)`, table, strings.Join(quotedCols, ", "), strings.Join(placeholders, ", "))
		case "UPDATE":
			set, where, err := buildUpdate(d, table, cols, args)
			if err != nil {
				return total, err
			}
			q = fmt.Sprintf(`UPDATE %q SET %s WHERE %s`, table, set, where)
		case "UPSERT":
			q = fmt.Sprintf(`INSERT INTO %q (%s) VALUES (%s) ON CONFLICT DO UPDATE SET %s`,
				table, strings.Join(quotedCols, ", "), strings.Join(placeholders, ", "), buildOnConflictSet(d, table, cols))
		case "REPLACE":
			q = fmt.Sprintf(`REPLACE INTO %q (%s) VALUES (%s)`, table, strings.Join(quotedCols, ", "), strings.Join(placeholders, ", "))
		}
		// args are bound positionally for INSERT/UPSERT/REPLACE; UPDATE has custom args.
		boundArgs := args
		if mode == "UPDATE" {
			boundArgs = reorderUpdateArgs(d, table, cols, args)
		}
		res, err := tx.ExecContext(ctx, q, boundArgs...)
		if err != nil {
			return total, err
		}
		aff, _ := res.RowsAffected()
		total += aff
	}
	return total, nil
}

func buildOnConflictSet(d *store.Database, table string, cols []string) string {
	t := d.Schema().FindTable(table)
	pkSet := map[string]bool{}
	if t != nil {
		for _, c := range t.PrimaryKeyColumns() {
			pkSet[c.Name] = true
		}
	}
	var sets []string
	for _, c := range cols {
		if pkSet[c] {
			continue
		}
		sets = append(sets, fmt.Sprintf(`%q=excluded.%q`, c, c))
	}
	if len(sets) == 0 {
		// all-pk row; just set the first.
		return fmt.Sprintf(`%q=excluded.%q`, cols[0], cols[0])
	}
	return strings.Join(sets, ", ")
}

func buildUpdate(d *store.Database, table string, cols []string, args []any) (set, where string, err error) {
	t := d.Schema().FindTable(table)
	if t == nil {
		return "", "", fmt.Errorf("unknown table %s", table)
	}
	pkCols := t.PrimaryKeyColumns()
	if len(pkCols) == 0 {
		return "", "", fmt.Errorf("table %s has no primary key", table)
	}
	pk := map[string]bool{}
	for _, c := range pkCols {
		pk[c.Name] = true
	}
	var sets, wheres []string
	for _, c := range cols {
		if pk[c] {
			wheres = append(wheres, fmt.Sprintf(`%q=?`, c))
		} else {
			sets = append(sets, fmt.Sprintf(`%q=?`, c))
		}
	}
	if len(sets) == 0 {
		sets = append(sets, fmt.Sprintf(`%q=%q`, cols[0], cols[0]))
	}
	if len(wheres) == 0 {
		return "", "", fmt.Errorf("update requires primary key columns")
	}
	return strings.Join(sets, ", "), strings.Join(wheres, " AND "), nil
}

func reorderUpdateArgs(d *store.Database, table string, cols []string, args []any) []any {
	t := d.Schema().FindTable(table)
	if t == nil {
		return args
	}
	pk := map[string]bool{}
	for _, c := range t.PrimaryKeyColumns() {
		pk[c.Name] = true
	}
	// UPDATE statement is "SET non-pk=? ... WHERE pk=?"; we need to reorder so
	// non-pk args come first, then pk args.
	var nonPk, pkArgs []any
	for i, c := range cols {
		if pk[c] {
			pkArgs = append(pkArgs, args[i])
		} else {
			nonPk = append(nonPk, args[i])
		}
	}
	return append(nonPk, pkArgs...)
}

func doDelete(ctx context.Context, d *store.Database, tx *sql.Tx, table string, ks *spannerpb.KeySet) (int64, error) {
	t := d.Schema().FindTable(table)
	if t == nil {
		return 0, fmt.Errorf("unknown table %s", table)
	}
	pkCols := t.PrimaryKeyColumns()
	if len(pkCols) == 0 {
		return 0, fmt.Errorf("delete requires primary key")
	}
	if ks.All {
		q := fmt.Sprintf(`DELETE FROM %q`, table)
		res, err := tx.ExecContext(ctx, q)
		if err != nil {
			return 0, err
		}
		return res.RowsAffected()
	}
	var total int64
	for _, key := range ks.Keys {
		// key is a ListValue of column values (PK order).
		where, args, err := buildKeyWhere(t, key)
		if err != nil {
			return total, err
		}
		q := fmt.Sprintf(`DELETE FROM %q WHERE %s`, table, where)
		res, err := tx.ExecContext(ctx, q, args...)
		if err != nil {
			return total, err
		}
		aff, _ := res.RowsAffected()
		total += aff
	}
	for _, rng := range ks.Ranges {
		// Range start..end inclusive/exclusive handled best-effort.
		for _, mode := range []string{"start", "end"} {
			var lv *structpb.ListValue
			if mode == "start" {
				lv = rng.GetStartClosed()
				if lv == nil {
					lv = rng.GetStartOpen()
				}
			} else {
				lv = rng.GetEndClosed()
				if lv == nil {
					lv = rng.GetEndOpen()
				}
			}
			if lv == nil {
				continue
			}
			where, args, err := buildKeyWhere(t, lv)
			if err != nil {
				return total, err
			}
			q := fmt.Sprintf(`DELETE FROM %q WHERE %s`, table, where)
			res, err := tx.ExecContext(ctx, q, args...)
			if err != nil {
				return total, err
			}
			aff, _ := res.RowsAffected()
			total += aff
		}
	}
	return total, nil
}

func buildKeyWhere(t *schema.Table, key *structpb.ListValue) (string, []any, error) {
	pks := t.PrimaryKeyColumns()
	if len(key.Values) != len(pks) {
		return "", nil, fmt.Errorf("key arity mismatch: got %d want %d", len(key.Values), len(pks))
	}
	var parts []string
	var args []any
	for i, c := range pks {
		v, err := spannertype.EncodeValue(key.Values[i], c.Type)
		if err != nil {
			return "", nil, err
		}
		parts = append(parts, fmt.Sprintf(`%q=?`, c.Name))
		args = append(args, v)
	}
	return strings.Join(parts, " AND "), args, nil
}

// ---------------- Read ----------------

// Read performs a point/range read and returns rows for the requested columns.
func Read(ctx context.Context, d *store.Database, tx *sql.Tx, req *ReadRequest) (*Result, error) {
	t := d.Schema().FindTable(req.Table)
	if t == nil {
		return nil, fmt.Errorf("unknown table %s", req.Table)
	}
	cols := req.Columns
	if len(cols) == 0 {
		for _, c := range t.Columns {
			cols = append(cols, c.Name)
		}
	}
	quoted := make([]string, len(cols))
	for i, c := range cols {
		quoted[i] = fmt.Sprintf("%q", c)
	}
	q := fmt.Sprintf(`SELECT %s FROM %q`, strings.Join(quoted, ", "), req.Table)
	var (
		where string
		args  []any
		err   error
	)
	if req.KeySet != nil {
		where, args, err = buildKeySetWhere(t, req.KeySet)
		if err != nil {
			return nil, err
		}
	}
	if where != "" {
		q += " WHERE " + where
	}
	// Order by primary key (Spanner returns sorted by PK).
	pks := t.PrimaryKeyColumns()
	if len(pks) > 0 {
		var ords []string
		for _, c := range pks {
			ord := c.PrimaryKeyOrder
			if ord == "" {
				ord = "ASC"
			}
			ords = append(ords, fmt.Sprintf(`%q %s`, c.Name, ord))
		}
		q += " ORDER BY " + strings.Join(ords, ", ")
	}
	if req.Limit > 0 {
		q += " LIMIT " + strconv.FormatInt(req.Limit, 10)
	}
	rows, err := tx.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := &Result{Fields: make([]*Field, 0, len(cols))}
	for _, c := range cols {
		col := t.ColumnByName(c)
		var ty *spannerpb.Type
		if col != nil {
			ty = col.Type
		}
		result.Fields = append(result.Fields, &Field{Name: c, Type: ty})
	}
	for rows.Next() {
		rawVals := make([]any, len(cols))
		holders := make([]any, len(cols))
		for i := range rawVals {
			holders[i] = &rawVals[i]
		}
		if err := rows.Scan(holders...); err != nil {
			return nil, err
		}
		row := make([]*structpb.Value, len(cols))
		for i, rv := range rawVals {
			v, err := spannertype.DecodeValue(toDriverValue(rv), result.Fields[i].Type)
			if err != nil {
				return nil, err
			}
			row[i] = v
		}
		result.Rows = append(result.Rows, row)
	}
	return result, rows.Err()
}

// ReadRequest is the input to Read.
type ReadRequest struct {
	Table   string
	Index   string
	Columns []string
	KeySet  *spannerpb.KeySet
	Limit   int64
}

func buildKeySetWhere(t *schema.Table, ks *spannerpb.KeySet) (string, []any, error) {
	if ks == nil {
		return "", nil, nil
	}
	if ks.All {
		return "", nil, nil
	}
	pks := t.PrimaryKeyColumns()
	if len(pks) == 0 {
		return "", nil, fmt.Errorf("no primary key")
	}
	var conds []string
	var args []any
	for _, key := range ks.Keys {
		if len(key.Values) != len(pks) {
			return "", nil, fmt.Errorf("key arity mismatch")
		}
		var parts []string
		for i, c := range pks {
			v, err := spannertype.EncodeValue(key.Values[i], c.Type)
			if err != nil {
				return "", nil, err
			}
			parts = append(parts, fmt.Sprintf(`%q=?`, c.Name))
			args = append(args, v)
		}
		conds = append(conds, "("+strings.Join(parts, " AND ")+")")
	}
	for _, rng := range ks.Ranges {
		// best-effort: use start closed / end closed as IN list bound for first PK.
		if len(pks) == 0 {
			continue
		}
		first := pks[0]
		if sc := rng.GetStartClosed(); sc != nil && len(sc.Values) > 0 {
			v, err := spannertype.EncodeValue(sc.Values[0], first.Type)
			if err != nil {
				return "", nil, err
			}
			conds = append(conds, fmt.Sprintf(`%q >= ?`, first.Name))
			args = append(args, v)
		}
		if ec := rng.GetEndClosed(); ec != nil && len(ec.Values) > 0 {
			v, err := spannertype.EncodeValue(ec.Values[0], first.Type)
			if err != nil {
				return "", nil, err
			}
			conds = append(conds, fmt.Sprintf(`%q <= ?`, first.Name))
			args = append(args, v)
		}
	}
	if len(conds) == 0 {
		return "", nil, nil
	}
	return strings.Join(conds, " OR "), args, nil
}
