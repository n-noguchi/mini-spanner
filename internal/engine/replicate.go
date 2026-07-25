package engine

import (
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"strings"

	"cloud.google.com/go/spanner/apiv1/spannerpb"
	structpb "google.golang.org/protobuf/types/known/structpb"

	"mini-spanner/internal/spannertype"
	"mini-spanner/internal/store"
)

// EncodeForReplication converts a typed param map (Spanner values + types) into
// a slice of named JSON args, and rewrites @name -> :name placeholders.
// This is what gets sent through Raft so followers can replay deterministically.
func EncodeForReplication(query string, params map[string]ParamValue) (string, []ReplicatedArg, error) {
	var out strings.Builder
	var args []ReplicatedArg
	i := 0
	for i < len(query) {
		c := query[i]
		if c == '\'' {
			out.WriteByte(c)
			i++
			for i < len(query) {
				out.WriteByte(query[i])
				if query[i] == '\'' {
					if i+1 < len(query) && query[i+1] == '\'' {
						out.WriteByte(query[i+1])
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
		if c == '@' {
			i++
			start := i
			for i < len(query) && isIdent(rune(query[i])) {
				i++
			}
			name := query[start:i]
			pv, ok := params[name]
			if !ok {
				// Allow missing param to be a literal @ (rare). Best effort: skip.
				out.WriteString("@" + name)
				continue
			}
			v, err := spannertype.EncodeValue(pv.Value, pv.Type)
			if err != nil {
				return "", nil, err
			}
			raw, err := json.Marshal(toJSONable(v))
			if err != nil {
				return "", nil, err
			}
			isBytes := pv.Type != nil && pv.Type.Code == spannerpb.TypeCode_BYTES
			args = append(args, ReplicatedArg{Name: name, JSONValue: raw, IsBytes: isBytes})
			out.WriteString(":" + name)
			continue
		}
		out.WriteByte(c)
		i++
	}
	return out.String(), args, nil
}

// toJSONable normalises driver.Value for JSON marshalling (e.g. []byte -> base64).
func toJSONable(v driver.Value) any {
	if b, ok := v.([]byte); ok {
		return b
	}
	return v
}

// ReplicatedArg is a named SQL parameter in JSON form.
type ReplicatedArg struct {
	Name      string
	JSONValue json.RawMessage
	IsBytes   bool
}

// MutationToStatements converts Spanner mutations into a list of parameterised
// SQL statements, so they can be replicated through Raft like DML.
func MutationToStatements(d *store.Database, mutations []*spannerpb.Mutation) ([]ReplicatedStatement, error) {
	var out []ReplicatedStatement
	for _, m := range mutations {
		switch op := m.Operation.(type) {
		case *spannerpb.Mutation_Insert:
			ss, err := writeStmt(d, op.Insert.Table, op.Insert.Columns, op.Insert.Values, "INSERT")
			if err != nil {
				return nil, err
			}
			out = append(out, ss...)
		case *spannerpb.Mutation_Update:
			ss, err := writeStmt(d, op.Update.Table, op.Update.Columns, op.Update.Values, "UPDATE")
			if err != nil {
				return nil, err
			}
			out = append(out, ss...)
		case *spannerpb.Mutation_InsertOrUpdate:
			ss, err := writeStmt(d, op.InsertOrUpdate.Table, op.InsertOrUpdate.Columns, op.InsertOrUpdate.Values, "UPSERT")
			if err != nil {
				return nil, err
			}
			out = append(out, ss...)
		case *spannerpb.Mutation_Replace:
			ss, err := writeStmt(d, op.Replace.Table, op.Replace.Columns, op.Replace.Values, "REPLACE")
			if err != nil {
				return nil, err
			}
			out = append(out, ss...)
		case *spannerpb.Mutation_Delete_:
			ss, err := deleteStmt(d, op.Delete.Table, op.Delete.KeySet)
			if err != nil {
				return nil, err
			}
			out = append(out, ss...)
		}
	}
	return out, nil
}

// ReplicatedStatement is a SQL statement plus its named JSON args.
type ReplicatedStatement struct {
	SQL  string
	Args []ReplicatedArg
}

func writeStmt(d *store.Database, table string, cols []string, rows []*structpb.ListValue, mode string) ([]ReplicatedStatement, error) {
	t := d.Schema().FindTable(table)
	if t == nil {
		return nil, fmt.Errorf("unknown table %s", table)
	}
	quotedCols := make([]string, len(cols))
	for i, c := range cols {
		quotedCols[i] = fmt.Sprintf("%q", c)
	}
	var out []ReplicatedStatement
	for _, lv := range rows {
		if len(lv.Values) != len(cols) {
			return nil, fmt.Errorf("column/value count mismatch for %s", table)
		}
		var args []ReplicatedArg
		placeholders := make([]string, len(cols))
		for i, c := range cols {
			col := t.ColumnByName(c)
			var ty *spannerpb.Type
			if col != nil {
				ty = col.Type
			}
			v, err := spannertype.EncodeValue(lv.Values[i], ty)
			if err != nil {
				return nil, err
			}
			raw, _ := json.Marshal(toJSONable(v))
			pname := fmt.Sprintf("p%d", i)
			isBytes := ty != nil && ty.Code == spannerpb.TypeCode_BYTES
			args = append(args, ReplicatedArg{Name: pname, JSONValue: raw, IsBytes: isBytes})
			placeholders[i] = ":" + pname
		}
		var q string
		switch mode {
		case "INSERT":
			q = fmt.Sprintf(`INSERT INTO %q (%s) VALUES (%s)`, table, strings.Join(quotedCols, ", "), strings.Join(placeholders, ", "))
		case "UPDATE":
			pkSet := make(map[string]bool)
			for _, pkc := range t.PrimaryKeyColumns() {
				pkSet[pkc.Name] = true
			}
			var setParts, whereParts []string
			for i, c := range cols {
				if pkSet[c] {
					whereParts = append(whereParts, fmt.Sprintf(`%q=%s`, c, placeholders[i]))
				} else {
					setParts = append(setParts, fmt.Sprintf(`%q=%s`, c, placeholders[i]))
				}
			}
			if len(setParts) == 0 {
				return nil, fmt.Errorf("UPDATE mutation requires non-PK columns for %s", table)
			}
			q = fmt.Sprintf(`UPDATE %q SET %s WHERE %s`, table, strings.Join(setParts, ", "), strings.Join(whereParts, " AND "))
		case "UPSERT":
			q = fmt.Sprintf(`INSERT INTO %q (%s) VALUES (%s) ON CONFLICT DO UPDATE SET %s`,
				table, strings.Join(quotedCols, ", "), strings.Join(placeholders, ", "), buildOnConflictSet(d, table, cols))
		case "REPLACE":
			q = fmt.Sprintf(`REPLACE INTO %q (%s) VALUES (%s)`, table, strings.Join(quotedCols, ", "), strings.Join(placeholders, ", "))
		}
		out = append(out, ReplicatedStatement{SQL: q, Args: args})
	}
	return out, nil
}

// deleteStmt builds one or more DELETE statements for a KeySet.
func deleteStmt(d *store.Database, table string, ks *spannerpb.KeySet) ([]ReplicatedStatement, error) {
	t := d.Schema().FindTable(table)
	if t == nil {
		return nil, fmt.Errorf("unknown table %s", table)
	}
	if ks.GetAll() {
		return []ReplicatedStatement{{SQL: fmt.Sprintf(`DELETE FROM %q`, table)}}, nil
	}
	pks := t.PrimaryKeyColumns()
	var out []ReplicatedStatement
	for _, key := range ks.GetKeys() {
		var parts []string
		var args []ReplicatedArg
		for i, c := range pks {
			v, err := spannertype.EncodeValue(key.GetValues()[i], c.Type)
			if err != nil {
				return nil, err
			}
			raw, _ := json.Marshal(toJSONable(v))
			pname := fmt.Sprintf("k%d", i)
			args = append(args, ReplicatedArg{Name: pname, JSONValue: raw})
			parts = append(parts, fmt.Sprintf(`%q=:%s`, c.Name, pname))
		}
		q := fmt.Sprintf(`DELETE FROM %q WHERE %s`, table, strings.Join(parts, " AND "))
		out = append(out, ReplicatedStatement{SQL: q, Args: args})
	}
	return out, nil
}
