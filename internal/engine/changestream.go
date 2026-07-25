package engine

import (
	"encoding/json"
	"fmt"

	"cloud.google.com/go/spanner/apiv1/spannerpb"
	structpb "google.golang.org/protobuf/types/known/structpb"

	"mini-spanner/internal/spannertype"
	"mini-spanner/internal/store"
)

// ChangeRecordInfo describes one row change derived from a mutation. Values are
// JSON-encoded in the SQLite storage representation.
type ChangeRecordInfo struct {
	Table      string
	ModType    string            // INSERT|UPDATE|UPSERT|REPLACE|DELETE
	PrimaryKey map[string]string // column -> JSON value
	NewValues  map[string]string // column -> JSON value (full row for writes)
	OldValues  map[string]string // column -> JSON value (best-effort)
}

// MutationToChangeRecords derives change records from a mutation batch. Each
// write mutation yields one record per row; delete yields one record per key.
func MutationToChangeRecords(d *store.Database, mutations []*spannerpb.Mutation) ([]ChangeRecordInfo, error) {
	var out []ChangeRecordInfo
	for _, m := range mutations {
		switch op := m.Operation.(type) {
		case *spannerpb.Mutation_Insert:
			rs, err := writeChange(d, op.Insert.Table, op.Insert.Columns, op.Insert.Values, "INSERT")
			if err != nil {
				return nil, err
			}
			out = append(out, rs...)
		case *spannerpb.Mutation_Update:
			rs, err := writeChange(d, op.Update.Table, op.Update.Columns, op.Update.Values, "UPDATE")
			if err != nil {
				return nil, err
			}
			out = append(out, rs...)
		case *spannerpb.Mutation_InsertOrUpdate:
			rs, err := writeChange(d, op.InsertOrUpdate.Table, op.InsertOrUpdate.Columns, op.InsertOrUpdate.Values, "INSERT_OR_UPDATE")
			if err != nil {
				return nil, err
			}
			out = append(out, rs...)
		case *spannerpb.Mutation_Replace:
			rs, err := writeChange(d, op.Replace.Table, op.Replace.Columns, op.Replace.Values, "REPLACE")
			if err != nil {
				return nil, err
			}
			out = append(out, rs...)
		case *spannerpb.Mutation_Delete_:
			rs, err := deleteChange(d, op.Delete.Table, op.Delete.KeySet)
			if err != nil {
				return nil, err
			}
			out = append(out, rs...)
		}
	}
	return out, nil
}

func writeChange(d *store.Database, table string, cols []string, rows []*structpb.ListValue, modType string) ([]ChangeRecordInfo, error) {
	t := d.Schema().FindTable(table)
	if t == nil {
		return nil, fmt.Errorf("unknown table %s", table)
	}
	pkSet := make(map[string]bool)
	for _, c := range t.PrimaryKeyColumns() {
		pkSet[c.Name] = true
	}
	var out []ChangeRecordInfo
	for _, lv := range rows {
		newVals := make(map[string]string, len(cols))
		pkVals := make(map[string]string)
		for i, c := range cols {
			col := t.ColumnByName(c)
			var ty *spannerpb.Type
			if col != nil {
				ty = col.Type
			}
			dv, err := spannertype.EncodeValue(lv.Values[i], ty)
			if err != nil {
				return nil, err
			}
			raw, err := json.Marshal(toJSONableValue(lv.Values[i], ty))
			if err != nil {
				return nil, err
			}
			newVals[c] = string(raw)
			if pkSet[c] {
				pkVals[c] = string(raw)
			}
			_ = dv
		}
		out = append(out, ChangeRecordInfo{
			Table: table, ModType: modType,
			PrimaryKey: pkVals, NewValues: newVals,
		})
	}
	return out, nil
}

func deleteChange(d *store.Database, table string, ks *spannerpb.KeySet) ([]ChangeRecordInfo, error) {
	t := d.Schema().FindTable(table)
	if t == nil {
		return nil, fmt.Errorf("unknown table %s", table)
	}
	pks := t.PrimaryKeyColumns()
	var out []ChangeRecordInfo
	if ks.GetAll() {
		// Cannot enumerate all keys cheaply; emit a wildcard record.
		out = append(out, ChangeRecordInfo{Table: table, ModType: "DELETE", PrimaryKey: map[string]string{"*": "\"*\""}})
		return out, nil
	}
	for _, key := range ks.GetKeys() {
		pkVals := make(map[string]string)
		for i, c := range pks {
			raw, err := json.Marshal(toJSONableValue(key.GetValues()[i], c.Type))
			if err != nil {
				return nil, err
			}
			pkVals[c.Name] = string(raw)
		}
		out = append(out, ChangeRecordInfo{
			Table: table, ModType: "DELETE", PrimaryKey: pkVals,
		})
	}
	return out, nil
}

// toJSONableValue converts a Spanner value into a JSON-encodable Go value using
// the SQLite storage representation (mirrors EncodeValue output).
func toJSONableValue(v *structpb.Value, t *spannerpb.Type) any {
	if v == nil {
		return nil
	}
	dv, err := spannertype.EncodeValue(v, t)
	if err != nil {
		return nil
	}
	return dv
}
