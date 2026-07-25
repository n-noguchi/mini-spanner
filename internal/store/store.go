// Package store provides the SQLite-backed persistence engine.
package store

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"cloud.google.com/go/spanner/apiv1/spannerpb"
	_ "modernc.org/sqlite"

	"mini-spanner/internal/schema"
	"mini-spanner/internal/spannertype"
)

// Store owns the on-disk layout for instances and databases.
type Store struct {
	rootDir string
	mu      sync.Mutex
	dbs     map[string]*Database
	meta    *sql.DB
}

// Open opens (or creates) a store rooted at rootDir.
func Open(rootDir string) (*Store, error) {
	if err := os.MkdirAll(rootDir, 0o755); err != nil {
		return nil, err
	}
	metaPath := filepath.Join(rootDir, "_meta.db")
	meta, err := sql.Open("sqlite", metaPath+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)")
	if err != nil {
		return nil, err
	}
	if err := meta.Ping(); err != nil {
		return nil, err
	}
	if _, err := meta.Exec(`CREATE TABLE IF NOT EXISTS instances (
		name TEXT PRIMARY KEY,
		config TEXT,
		display_name TEXT,
		created_at TEXT
	)`); err != nil {
		return nil, err
	}
	if _, err := meta.Exec(`CREATE TABLE IF NOT EXISTS databases (
		name TEXT PRIMARY KEY,
		instance TEXT NOT NULL,
		dialect TEXT NOT NULL,
		created_at TEXT
	)`); err != nil {
		return nil, err
	}
	s := &Store{rootDir: rootDir, dbs: map[string]*Database{}, meta: meta}
	return s, nil
}

// Close closes all underlying connections.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var firstErr error
	for _, d := range s.dbs {
		if err := d.db.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if err := s.meta.Close(); err != nil && firstErr == nil {
		firstErr = err
	}
	return firstErr
}

// ---------------- Instances ----------------

// Instance is an in-memory record of a Spanner instance.
type Instance struct {
	Name        string
	Config      string
	DisplayName string
	CreatedAt   string
}

// CreateInstance records a new instance.
func (s *Store) CreateInstance(inst Instance) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.meta.Exec(`INSERT OR REPLACE INTO instances(name, config, display_name, created_at) VALUES(?,?,?,?)`,
		inst.Name, inst.Config, inst.DisplayName, inst.CreatedAt)
	return err
}

// GetInstance returns an instance by name.
func (s *Store) GetInstance(name string) (*Instance, error) {
	row := s.meta.QueryRow(`SELECT name, config, display_name, created_at FROM instances WHERE name=?`, name)
	var inst Instance
	if err := row.Scan(&inst.Name, &inst.Config, &inst.DisplayName, &inst.CreatedAt); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	return &inst, nil
}

// ListInstances returns all instances.
func (s *Store) ListInstances() ([]*Instance, error) {
	rows, err := s.meta.Query(`SELECT name, config, display_name, created_at FROM instances ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*Instance
	for rows.Next() {
		var inst Instance
		if err := rows.Scan(&inst.Name, &inst.Config, &inst.DisplayName, &inst.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, &inst)
	}
	return out, rows.Err()
}

// DeleteInstance removes an instance and all its databases.
func (s *Store) DeleteInstance(name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	// gather databases for this instance.
	rows, err := s.meta.Query(`SELECT name FROM databases WHERE instance=?`, name)
	if err != nil {
		return err
	}
	var dbNames []string
	for rows.Next() {
		var n string
		_ = rows.Scan(&n)
		dbNames = append(dbNames, n)
	}
	rows.Close()
	for _, n := range dbNames {
		if d, ok := s.dbs[n]; ok {
			_ = d.db.Close()
			delete(s.dbs, n)
		}
		_ = os.Remove(filepath.Join(s.rootDir, sanitize(n)+".db"))
	}
	_, err = s.meta.Exec(`DELETE FROM databases WHERE instance=?`, name)
	if err != nil {
		return err
	}
	_, err = s.meta.Exec(`DELETE FROM instances WHERE name=?`, name)
	return err
}

// ---------------- Databases ----------------

// Database is a handle to a Spanner database (one SQLite file).
type Database struct {
	fullName string
	instance string
	dialect  string
	path     string
	db       *sql.DB
	mu       sync.Mutex
	schema   *schema.Database
	schemaMu sync.RWMutex
}

// FullName returns the resource name (projects/.../databases/...).
func (d *Database) FullName() string { return d.fullName }

// Instance returns the instance resource name.
func (d *Database) Instance() string { return d.instance }

// Dialect returns the database dialect.
func (d *Database) Dialect() string { return d.dialect }

// Schema returns the current parsed schema.
func (d *Database) Schema() *schema.Database {
	d.schemaMu.RLock()
	defer d.schemaMu.RUnlock()
	return d.schema
}

// CreateDatabase opens (or creates) a Spanner database.
func (s *Store) CreateDatabase(fullName, instance, dialect string) (*Database, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if d, ok := s.dbs[fullName]; ok {
		return d, nil
	}
	path := filepath.Join(s.rootDir, sanitize(fullName)+".db")
	conn, err := sql.Open("sqlite", path+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(ON)")
	if err != nil {
		return nil, err
	}
	if err := conn.Ping(); err != nil {
		_ = conn.Close()
		return nil, err
	}
	// Initialise internal schema store.
	if _, err := conn.Exec(`CREATE TABLE IF NOT EXISTS _spanner_schema (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		statement TEXT NOT NULL,
		applied_at TEXT NOT NULL
	)`); err != nil {
		_ = conn.Close()
		return nil, err
	}
	d := &Database{
		fullName: fullName, instance: instance, dialect: dialect,
		path: path, db: conn, schema: &schema.Database{},
	}
	s.dbs[fullName] = d
	return d, nil
}

// GetDatabase returns an open database by full name.
func (s *Store) GetDatabase(fullName string) (*Database, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if d, ok := s.dbs[fullName]; ok {
		return d, nil
	}
	// Check metadata; open lazily.
	var inst, dial string
	row := s.meta.QueryRow(`SELECT instance, dialect FROM databases WHERE name=?`, fullName)
	if err := row.Scan(&inst, &dial); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	path := filepath.Join(s.rootDir, sanitize(fullName)+".db")
	conn, err := sql.Open("sqlite", path+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(ON)")
	if err != nil {
		return nil, err
	}
	if err := conn.Ping(); err != nil {
		_ = conn.Close()
		return nil, err
	}
	d := &Database{fullName: fullName, instance: inst, dialect: dial, path: path, db: conn, schema: &schema.Database{}}
	// Replay DDL history.
	if err := d.replayDDL(); err != nil {
		_ = conn.Close()
		return nil, err
	}
	s.dbs[fullName] = d
	return d, nil
}

// RecordDatabase inserts a database row in the metadata.
func (s *Store) RecordDatabase(fullName, instance, dialect, createdAt string) error {
	_, err := s.meta.Exec(`INSERT OR REPLACE INTO databases(name, instance, dialect, created_at) VALUES(?,?,?,?)`,
		fullName, instance, dialect, createdAt)
	return err
}

// ListDatabases returns all databases.
func (s *Store) ListDatabases(instance string) ([]*Database, error) {
	q := `SELECT name, instance, dialect FROM databases`
	args := []any{}
	if instance != "" {
		q += ` WHERE instance=?`
		args = append(args, instance)
	}
	q += ` ORDER BY name`
	rows, err := s.meta.Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*Database
	for rows.Next() {
		var name, inst, dial string
		if err := rows.Scan(&name, &inst, &dial); err != nil {
			return nil, err
		}
		d, err := s.GetDatabase(name)
		if err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

// DropDatabase removes a database file and metadata.
func (s *Store) DropDatabase(fullName string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if d, ok := s.dbs[fullName]; ok {
		_ = d.db.Close()
		delete(s.dbs, fullName)
	}
	_ = os.Remove(filepath.Join(s.rootDir, sanitize(fullName)+".db"))
	_, err := s.meta.Exec(`DELETE FROM databases WHERE name=?`, fullName)
	return err
}

// ---------------- DDL ----------------

// ApplyDDL applies DDL statements to the database, persisting both the
// Spanner schema model and the SQLite tables.
func (d *Database) ApplyDDL(statements []string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	// Parse using the existing schema as base.
	updated, err := schema.ParseDDL(d.Schema(), statements)
	if err != nil {
		return err
	}
	tx, err := d.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	// Apply DDL to SQLite (idempotent-ish; we diff).
	if err := applySchemaDiff(tx, d.Schema(), updated); err != nil {
		return err
	}
	// Record DDL statements.
	for _, st := range statements {
		if _, err := tx.Exec(`INSERT INTO _spanner_schema(statement, applied_at) VALUES(?, datetime('now'))`, st); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	d.schemaMu.Lock()
	d.schema = updated
	d.schemaMu.Unlock()
	// Materialise internal change-record tables for any change streams.
	if err := d.ensureChangeStreamTables(); err != nil {
		return err
	}
	return nil
}

// ChangeRecordTable returns the internal table name for a change stream.
func ChangeRecordTable(streamName string) string {
	return "_change_records_" + streamName
}

// ensureChangeStreamTables creates/drops the internal change-record tables to
// mirror the current set of change streams in the schema.
func (d *Database) ensureChangeStreamTables() error {
	d.schemaMu.RLock()
	streams := map[string]bool{}
	for _, cs := range d.schema.ChangeStreams {
		streams[cs.Name] = true
	}
	d.schemaMu.RUnlock()
	for name := range streams {
		tbl := ChangeRecordTable(name)
		q := fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %q (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			commit_timestamp TEXT NOT NULL,
			transaction_id TEXT NOT NULL,
			table_name TEXT NOT NULL,
			mod_type TEXT NOT NULL,
			primary_key TEXT NOT NULL,
			old_values TEXT,
			new_values TEXT,
			record_seq INTEGER
		)`, tbl)
		if _, err := d.db.Exec(q); err != nil {
			return fmt.Errorf("create change-stream table %s: %w", tbl, err)
		}
	}
	return nil
}

func (d *Database) replayDDL() error {
	rows, err := d.db.Query(`SELECT statement FROM _spanner_schema ORDER BY id`)
	if err != nil {
		return err
	}
	var stmts []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			rows.Close()
			return err
		}
		stmts = append(stmts, s)
	}
	rows.Close()
	if len(stmts) == 0 {
		return nil
	}
	updated, err := schema.ParseDDL(&schema.Database{}, stmts)
	if err != nil {
		return err
	}
	d.schemaMu.Lock()
	d.schema = updated
	d.schemaMu.Unlock()
	return nil
}

// GetDDL returns the recorded DDL statements.
func (d *Database) GetDDL() ([]string, error) {
	rows, err := d.db.Query(`SELECT statement FROM _spanner_schema ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// applySchemaDiff transforms SQLite tables from current to target schema.
func applySchemaDiff(tx *sql.Tx, current, target *schema.Database) error {
	currentByName := map[string]*schema.Table{}
	for _, t := range current.Tables {
		currentByName[t.Name] = t
	}
	targetByName := map[string]*schema.Table{}
	for _, t := range target.Tables {
		targetByName[t.Name] = t
	}
	// DROP removed tables.
	for name := range currentByName {
		if _, ok := targetByName[name]; !ok {
			if _, err := tx.Exec(fmt.Sprintf(`DROP TABLE IF EXISTS %q`, name)); err != nil {
				return err
			}
		}
	}
	// CREATE new tables / ALTER changed.
	for _, t := range target.Tables {
		if cur, ok := currentByName[t.Name]; !ok {
			if err := createSQLiteTable(tx, t); err != nil {
				return err
			}
		} else {
			if err := alterSQLiteTable(tx, cur, t); err != nil {
				return err
			}
		}
	}
	// Validate INTERLEAVE parent PK prefix and install ON DELETE CASCADE triggers.
	if err := validateInterleaveSchema(target); err != nil {
		return err
	}
	if err := ensureInterleaveTriggers(tx, target); err != nil {
		return err
	}
	return nil
}

// validateInterleaveSchema enforces the Spanner rule that an interleaved child's
// primary key begins with the parent's full primary key.
func validateInterleaveSchema(db *schema.Database) error {
	for _, child := range db.Tables {
		if child.Parent == "" {
			continue
		}
		parent := db.FindTable(child.Parent)
		if parent == nil {
			return fmt.Errorf("interleaved table %q references unknown parent %q", child.Name, child.Parent)
		}
		parentPK := parent.PrimaryKeyColumns()
		childPK := child.PrimaryKeyColumns()
		if len(childPK) < len(parentPK) {
			return fmt.Errorf("interleaved table %q primary key must start with parent %q key", child.Name, parent.Name)
		}
		for i, pc := range parentPK {
			if !strings.EqualFold(childPK[i].Name, pc.Name) {
				return fmt.Errorf("interleaved table %q primary key column %d must be %q (parent %q key), got %q",
					child.Name, i+1, pc.Name, parent.Name, childPK[i].Name)
			}
		}
	}
	return nil
}

// ensureInterleaveTriggers installs SQLite triggers that emulate
// INTERLEAVE IN PARENT ... ON DELETE CASCADE for every cascade child.
func ensureInterleaveTriggers(tx *sql.Tx, db *schema.Database) error {
	for _, child := range db.Tables {
		if child.Parent == "" || !strings.EqualFold(child.OnDelete, "CASCADE") {
			continue
		}
		parent := db.FindTable(child.Parent)
		if parent == nil {
			continue
		}
		parentPK := parent.PrimaryKeyColumns()
		childPK := child.PrimaryKeyColumns()
		if len(childPK) < len(parentPK) {
			continue
		}
		trigName := fmt.Sprintf("_cascade_%s_%s", parent.Name, child.Name)
		// Match the child rows whose leading PK columns equal the deleted parent row.
		var conds []string
		for i, pc := range parentPK {
			conds = append(conds, fmt.Sprintf(`%q = old.%q`, childPK[i].Name, pc.Name))
		}
		if _, err := tx.Exec(fmt.Sprintf(`DROP TRIGGER IF EXISTS %q`, trigName)); err != nil {
			return err
		}
		createQ := fmt.Sprintf(`CREATE TRIGGER %q AFTER DELETE ON %q BEGIN DELETE FROM %q WHERE %s; END`,
			trigName, parent.Name, child.Name, strings.Join(conds, " AND "))
		if _, err := tx.Exec(createQ); err != nil {
			return fmt.Errorf("create cascade trigger for %s: %w", child.Name, err)
		}
	}
	return nil
}

func createSQLiteTable(tx *sql.Tx, t *schema.Table) error {
	var parts []string
	for _, c := range t.Columns {
		if c.GeneratedExpr != "" {
			// Generated column: SQLite supports GENERATED ALWAYS AS (expr) STORED.
			parts = append(parts, fmt.Sprintf(`%q %s GENERATED ALWAYS AS (%s) STORED`, c.Name, spannertype.SQLiteType(c.Type), c.GeneratedExpr))
			continue
		}
		col := fmt.Sprintf(`%q %s`, c.Name, spannertype.SQLiteType(c.Type))
		if c.NotNull {
			col += " NOT NULL"
		}
		parts = append(parts, col)
	}
	var pks []string
	for _, c := range t.Columns {
		if c.IsPrimaryKey {
			pks = append(pks, fmt.Sprintf(`%q`, c.Name))
		}
	}
	if len(pks) > 0 {
		parts = append(parts, "PRIMARY KEY ("+strings.Join(pks, ", ")+")")
	}
	q := fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %q (%s)`, t.Name, strings.Join(parts, ", "))
	if _, err := tx.Exec(q); err != nil {
		return fmt.Errorf("create table %s: %w", t.Name, err)
	}
	// Interleaved children: enforce parent PK prefix via a CHECK-free constraint
	// (SQLite can't enforce composite PK ordering cheaply). Parent rows presence
	// is best-effort.
	return nil
}

func alterSQLiteTable(tx *sql.Tx, old, neu *schema.Table) error {
	// Add columns that are in neu but not old.
	oldCols := map[string]bool{}
	for _, c := range old.Columns {
		oldCols[c.Name] = true
	}
	for _, c := range neu.Columns {
		if !oldCols[c.Name] {
			q := fmt.Sprintf(`ALTER TABLE %q ADD COLUMN %q %s`, neu.Name, c.Name, spannertype.SQLiteType(c.Type))
			if c.NotNull {
				q += " NOT NULL DEFAULT ''"
			}
			if _, err := tx.Exec(q); err != nil {
				return err
			}
		}
	}
	return nil
}

// BeginTx starts a SQL transaction on the underlying SQLite connection.
func (d *Database) BeginTx() (*sql.Tx, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.db.Begin()
}

// DB returns the underlying *sql.DB (used for ad-hoc queries).
func (d *Database) DB() *sql.DB {
	return d.db
}

// FindTableColumn returns the spannerpb.Type of a column or nil.
func (d *Database) FindTableColumn(table, col string) *spannerpb.Type {
	t := d.Schema().FindTable(table)
	if t == nil {
		return nil
	}
	c := t.ColumnByName(col)
	if c == nil {
		return nil
	}
	return c.Type
}

func sanitize(name string) string {
	r := strings.NewReplacer("/", "_", "\\", "_", ":", "_", " ", "_")
	return r.Replace(name)
}

// openSQLite opens a SQLite database with the standard pragmas used by
// mini-spanner (busy timeout + WAL + foreign keys).
func openSQLite(path string) (*sql.DB, error) {
	db, err := sql.Open("sqlite", path+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(ON)")
	if err != nil {
		return nil, err
	}
	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, err
	}
	return db, nil
}

// TableExists reports whether a table is defined in the schema.
func (d *Database) TableExists(name string) bool {
	return d.Schema().FindTable(name) != nil
}
