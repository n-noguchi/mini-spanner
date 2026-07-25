package compat

import (
	"context"
	"testing"

	"cloud.google.com/go/spanner"
)

// TestRWTransaction_AtomicMultipleDML verifies that multiple DML inside one
// ReadWriteTransaction are committed atomically.
func TestRWTransaction_AtomicMultipleDML(t *testing.T) {
	db, cleanup := newDatabase(t, `CREATE TABLE A (
		Id INT64 NOT NULL,
		V INT64
	) PRIMARY KEY (Id)`)
	defer cleanup()

	client := newClient(t, db)
	defer client.Close()
	ctx := context.Background()

	_, err := client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		if _, err := txn.Update(ctx, spanner.Statement{
			SQL: "INSERT INTO A (Id, V) VALUES (1, 10)",
		}); err != nil {
			return err
		}
		if _, err := txn.Update(ctx, spanner.Statement{
			SQL: "INSERT INTO A (Id, V) VALUES (2, 20)",
		}); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		t.Fatalf("rw transaction: %v", err)
	}

	iter := client.Single().Query(ctx, spanner.Statement{SQL: "SELECT COUNT(*) FROM A"})
	count := int64(0)
	_ = iter.Do(func(r *spanner.Row) error { _ = r.Columns(&count); return nil })
	if count != 2 {
		t.Fatalf("want 2 rows, got %d", count)
	}
}

// TestBatchDML verifies ExecuteBatchDml.
func TestBatchDML(t *testing.T) {
	db, cleanup := newDatabase(t, `CREATE TABLE B (
		Id INT64 NOT NULL,
		V STRING(50)
	) PRIMARY KEY (Id)`)
	defer cleanup()

	client := newClient(t, db)
	defer client.Close()
	ctx := context.Background()

	_, err := client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		_, err := txn.BatchUpdate(ctx, []spanner.Statement{
			{SQL: "INSERT INTO B (Id, V) VALUES (1, 'x')"},
			{SQL: "INSERT INTO B (Id, V) VALUES (2, 'y')"},
			{SQL: "INSERT INTO B (Id, V) VALUES (3, 'z')"},
		})
		return err
	})
	if err != nil {
		t.Fatalf("batch dml: %v", err)
	}
	iter := client.Single().Query(ctx, spanner.Statement{SQL: "SELECT COUNT(*) FROM B"})
	count := int64(0)
	_ = iter.Do(func(r *spanner.Row) error { _ = r.Columns(&count); return nil })
	if count != 3 {
		t.Fatalf("want 3 rows, got %d", count)
	}
}

// TestReadOnly_SingleUse verifies a read-only snapshot query.
func TestReadOnly_SingleUse(t *testing.T) {
	db, cleanup := newDatabase(t, `CREATE TABLE R (
		Id INT64 NOT NULL
	) PRIMARY KEY (Id)`)
	defer cleanup()

	client := newClient(t, db)
	defer client.Close()
	ctx := context.Background()

	_, _ = client.Apply(ctx, []*spanner.Mutation{
		spanner.Insert("R", []string{"Id"}, []any{int64(1)}),
	})
	row, err := client.Single().ReadRow(ctx, "R", spanner.Key{int64(1)}, []string{"Id"})
	if err != nil {
		t.Fatalf("read only: %v", err)
	}
	var id int64
	_ = row.Columns(&id)
	if id != 1 {
		t.Fatalf("got %d", id)
	}
}
