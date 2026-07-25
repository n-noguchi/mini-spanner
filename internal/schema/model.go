// Package schema models Spanner schema objects and parses Spanner DDL.
package schema

import (
	"fmt"
	"strings"

	"cloud.google.com/go/spanner/apiv1/spannerpb"

	"mini-spanner/internal/graph"
)

// Column describes a single table column.
type Column struct {
	Name                string
	Type                *spannerpb.Type
	NotNull             bool
	AllowCommitTimestamp bool
	GeneratedExpr       string // non-empty => STORED generated column
	IsPrimaryKey        bool
	PrimaryKeyOrder     string // ASC|DESC for PK columns
}

// Table describes a Spanner table.
type Table struct {
	Name       string
	Columns    []*Column
	Parent     string // INTERLEAVE IN PARENT name
	OnDelete   string // CASCADE|NO_ACTION
	RowDeletionPolicy *RowDeletionPolicy
}

// RowDeletionPolicy describes a TTL row deletion policy.
type RowDeletionPolicy struct {
	Column string
	OlderThan string // e.g. "INTERVAL 30 DAY"
}

// Index describes a secondary index.
type Index struct {
	Name       string
	Table      string
	Columns    []IndexColumn
	Storing    []string
	InterleaveIn string
	Unique     bool
	NullFiltered bool
}

// IndexColumn is one column of an index.
type IndexColumn struct {
	Name  string
	Order string // ASC|DESC
}

// ChangeStream describes a Spanner change stream.
type ChangeStream struct {
	Name              string
	WatchAll          bool
	WatchTables       []ChangeStreamTable
	RetentionPeriod   string
	ValueCaptureType  string
	ExcludeTTLDeletes bool
	ExcludeInsert     bool
	ExcludeUpdate     bool
	ExcludeDelete     bool
	AllowTxnExclusion bool
}

// ChangeStreamTable is a table (and optional columns) watched by a stream.
type ChangeStreamTable struct {
	Name    string
	Columns []string
}

// FindTable returns a table by name (case-insensitive) or nil.
func (d *Database) FindTable(name string) *Table {
	for _, t := range d.Tables {
		if strings.EqualFold(t.Name, name) {
			return t
		}
	}
	return nil
}

// ColumnByName returns a column by name (case-insensitive).
func (t *Table) ColumnByName(name string) *Column {
	for _, c := range t.Columns {
		if strings.EqualFold(c.Name, name) {
			return c
		}
	}
	return nil
}

// PrimaryKeyColumns returns the ordered list of PK columns.
func (t *Table) PrimaryKeyColumns() []*Column {
	var out []*Column
	for _, c := range t.Columns {
		if c.IsPrimaryKey {
			out = append(out, c)
		}
	}
	return out
}

// Database holds the parsed schema of one Spanner database.
type Database struct {
	Tables        []*Table
	Indexes       []*Index
	ChangeStreams []*ChangeStream
	DDLMessages   []string // raw DDL statements, for GetDatabaseDdl
	PropertyGraphs []*graph.PropertyGraph
}

// FindIndex returns an index by name (case-insensitive).
func (d *Database) FindIndex(name string) *Index {
	for _, i := range d.Indexes {
		if strings.EqualFold(i.Name, name) {
			return i
		}
	}
	return nil
}

// FindChangeStream returns a change stream by name (case-insensitive).
func (d *Database) FindChangeStream(name string) *ChangeStream {
	for _, cs := range d.ChangeStreams {
		if strings.EqualFold(cs.Name, name) {
			return cs
		}
	}
	return nil
}

// Clone returns a deep-ish copy of the database schema.
func (d *Database) Clone() *Database {
	if d == nil {
		return nil
	}
	nd := &Database{DDLMessages: append([]string(nil), d.DDLMessages...)}
	for _, t := range d.Tables {
		nt := &Table{Name: t.Name, Parent: t.Parent, OnDelete: t.OnDelete, RowDeletionPolicy: t.RowDeletionPolicy}
		for _, c := range t.Columns {
			nt.Columns = append(nt.Columns, &Column{
				Name: c.Name, Type: c.Type, NotNull: c.NotNull,
				AllowCommitTimestamp: c.AllowCommitTimestamp, GeneratedExpr: c.GeneratedExpr,
				IsPrimaryKey: c.IsPrimaryKey, PrimaryKeyOrder: c.PrimaryKeyOrder,
			})
		}
		nd.Tables = append(nd.Tables, nt)
	}
	for _, i := range d.Indexes {
		ni := *i
		ni.Columns = append([]IndexColumn(nil), i.Columns...)
		ni.Storing = append([]string(nil), i.Storing...)
		nd.Indexes = append(nd.Indexes, &ni)
	}
	for _, cs := range d.ChangeStreams {
		ncs := *cs
		nd.ChangeStreams = append(nd.ChangeStreams, &ncs)
	}
	nd.PropertyGraphs = append([]*graph.PropertyGraph(nil), d.PropertyGraphs...)
	return nd
}

// EnsureType validates a parsed Type is non-nil.
func EnsureType(t *spannerpb.Type) error {
	if t == nil {
		return fmt.Errorf("missing type")
	}
	return nil
}
