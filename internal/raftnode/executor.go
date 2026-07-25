package raftnode

import (
	"database/sql"
	"database/sql/driver"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"

	"mini-spanner/internal/schema"
	"mini-spanner/internal/store"
)

// LocalExecutor replays DML/mutation-derived SQL statements on each node.
type LocalExecutor struct {
	store *store.Store
}

// NewLocalExecutor constructs an executor backed by the local store.
func NewLocalExecutor(s *store.Store) *LocalExecutor {
	return &LocalExecutor{store: s}
}

// Apply runs the given command against the local store.
func (e *LocalExecutor) Apply(cmd Command) ApplyResult {
	switch cmd.Type {
	case CmdExecuteDML, CmdApplyMutations:
		return e.execStatements(cmd)
	}
	return ApplyResult{Error: "executor: unknown command " + string(cmd.Type)}
}

func (e *LocalExecutor) execStatements(cmd Command) ApplyResult {
	var p ExecuteStatementsPayload
	if err := json.Unmarshal(cmd.Payload, &p); err != nil {
		return ApplyResult{Error: err.Error()}
	}
	d, err := e.store.GetDatabase(p.Database)
	if err != nil {
		return ApplyResult{Error: err.Error()}
	}
	if d == nil {
		return ApplyResult{Error: "database not found: " + p.Database}
	}
	tx, err := d.BeginTx()
	if err != nil {
		return ApplyResult{Error: err.Error()}
	}
	var total int64
	for _, st := range p.Statements {
		args := make([]any, 0, len(st.Args))
		for _, na := range st.Args {
			var v interface{}
			if err := json.Unmarshal(na.Value, &v); err != nil {
				_ = tx.Rollback()
				return ApplyResult{Error: err.Error()}
			}
			// JSON encodes []byte as a base64 string; restore raw bytes for
			// BLOB columns so SQLite stores them as binary, not text.
			if na.IsBytes {
				if s, ok := v.(string); ok {
					if decoded, err := base64.StdEncoding.DecodeString(s); err == nil {
						v = decoded
					}
				}
			}
			args = append(args, sql.Named(na.Name, normalizeValue(v)))
		}
		res, err := tx.Exec(st.SQL, args...)
		if err != nil {
			_ = tx.Rollback()
			return ApplyResult{Error: err.Error()}
		}
		aff, _ := res.RowsAffected()
		total += aff
	}
	// Record change-stream entries for any tracked modifications.
	if len(p.ChangeRecords) > 0 {
		if err := recordChanges(tx, d, p); err != nil {
			_ = tx.Rollback()
			return ApplyResult{Error: err.Error()}
		}
	}
	if err := tx.Commit(); err != nil {
		return ApplyResult{Error: err.Error()}
	}
	return ApplyResult{RowsAffected: total}
}

// recordChanges writes one row per (change record, watching stream).
func recordChanges(tx *sql.Tx, d *store.Database, p ExecuteStatementsPayload) error {
	sch := d.Schema()
	if sch == nil || len(sch.ChangeStreams) == 0 {
		return nil
	}
	seq := 0
	for _, cr := range p.ChangeRecords {
		for _, cs := range sch.ChangeStreams {
			if !streamWatches(cs, cr.Table) {
				continue
			}
			if err := insertChangeRecord(tx, cs.Name, cr, p.CommitTimestamp, p.TransactionID, seq); err != nil {
				return err
			}
			seq++
		}
	}
	return nil
}

func streamWatches(cs *schema.ChangeStream, table string) bool {
	if cs.WatchAll {
		return true
	}
	for _, t := range cs.WatchTables {
		if strings.EqualFold(t.Name, table) {
			return true
		}
	}
	return false
}

func insertChangeRecord(tx *sql.Tx, stream string, cr ChangeRecordSpec, commitTS, txnID string, seq int) error {
	pkJSON, _ := json.Marshal(cr.PrimaryKey)
	oldJSON, _ := json.Marshal(cr.OldValues)
	newJSON, _ := json.Marshal(cr.NewValues)
	if commitTS == "" {
		commitTS = "1970-01-01T00:00:00Z"
	}
	if txnID == "" {
		txnID = "auto"
	}
	tbl := store.ChangeRecordTable(stream)
	q := fmt.Sprintf(`INSERT INTO %q (commit_timestamp, transaction_id, table_name, mod_type, primary_key, old_values, new_values, record_seq) VALUES (?,?,?,?,?,?,?,?)`, tbl)
	_, err := tx.Exec(q, commitTS, txnID, cr.Table, cr.ModType, string(pkJSON), string(oldJSON), string(newJSON), seq)
	return err
}

// normalizeValue converts a JSON-decoded value into a driver.Value that SQLite
// accepts. Numbers that are whole become int64 to match INTEGER columns.
func normalizeValue(v interface{}) driver.Value {
	switch x := v.(type) {
	case float64:
		if x == float64(int64(x)) {
			return int64(x)
		}
		return x
	case bool:
		return x
	case string:
		return x
	case []interface{}:
		return v
	default:
		return v
	}
}
