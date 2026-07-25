package compat

import (
	"context"
	"testing"

	"cloud.google.com/go/spanner"
)

// TestRead_KeySet verifies multi-key and full-table reads.
func TestRead_KeySet(t *testing.T) {
	db, cleanup := newDatabase(t, `CREATE TABLE K (
		Id INT64 NOT NULL,
		V STRING(50)
	) PRIMARY KEY (Id)`)
	defer cleanup()

	client := newClient(t, db)
	defer client.Close()
	ctx := context.Background()

	for i := int64(1); i <= 5; i++ {
		_, _ = client.Apply(ctx, []*spanner.Mutation{
			spanner.Insert("K", []string{"Id", "V"}, []any{i, "v"}),
		})
	}

	// Multi-key read
	iter := client.Single().Read(ctx, "K", spanner.KeySetFromKeys(
		spanner.Key{int64(2)}, spanner.Key{int64(4)},
	), []string{"Id"})
	got := map[int64]bool{}
	_ = iter.Do(func(r *spanner.Row) error {
		var id int64
		_ = r.Columns(&id)
		got[id] = true
		return nil
	})
	if !got[2] || !got[4] || len(got) != 2 {
		t.Fatalf("multi-key read got %v", got)
	}

	// Full-table read
	iter = client.Single().Read(ctx, "K", spanner.AllKeys(), []string{"Id"})
	count := 0
	_ = iter.Do(func(r *spanner.Row) error { count++; return nil })
	if count != 5 {
		t.Fatalf("full read want 5 rows, got %d", count)
	}
}

// TestQuery_OrderBy verifies ordered reads return rows in primary-key order.
func TestQuery_OrderBy(t *testing.T) {
	db, cleanup := newDatabase(t, `CREATE TABLE O (
		Id INT64 NOT NULL,
		V STRING(50)
	) PRIMARY KEY (Id)`)
	defer cleanup()

	client := newClient(t, db)
	defer client.Close()
	ctx := context.Background()

	// Insert out of order
	for _, id := range []int64{3, 1, 2} {
		_, _ = client.Apply(ctx, []*spanner.Mutation{
			spanner.Insert("O", []string{"Id", "V"}, []any{id, "x"}),
		})
	}

	iter := client.Single().Query(ctx, spanner.Statement{
		SQL: "SELECT Id FROM O ORDER BY Id",
	})
	var ids []int64
	_ = iter.Do(func(r *spanner.Row) error {
		var id int64
		_ = r.Columns(&id)
		ids = append(ids, id)
		return nil
	})
	if len(ids) != 3 || ids[0] != 1 || ids[1] != 2 || ids[2] != 3 {
		t.Fatalf("order got %v want [1 2 3]", ids)
	}
}

// TestUpdate_Delete verifies DML UPDATE and DELETE.
func TestUpdate_Delete(t *testing.T) {
	db, cleanup := newDatabase(t, `CREATE TABLE U (
		Id INT64 NOT NULL,
		V STRING(50)
	) PRIMARY KEY (Id)`)
	defer cleanup()

	client := newClient(t, db)
	defer client.Close()
	ctx := context.Background()

	_, _ = client.Apply(ctx, []*spanner.Mutation{
		spanner.Insert("U", []string{"Id", "V"}, []any{int64(1), "old"}),
	})

	_, err := client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		_, err := txn.Update(ctx, spanner.Statement{
			SQL: "UPDATE U SET V = 'new' WHERE Id = 1",
		})
		return err
	})
	if err != nil {
		t.Fatalf("update: %v", err)
	}
	row, _ := client.Single().ReadRow(ctx, "U", spanner.Key{int64(1)}, []string{"V"})
	var v string
	_ = row.Columns(&v)
	if v != "new" {
		t.Fatalf("got %s want new", v)
	}

	_, err = client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		_, err := txn.Update(ctx, spanner.Statement{SQL: "DELETE FROM U WHERE Id = 1"})
		return err
	})
	if err != nil {
		t.Fatalf("delete: %v", err)
	}
	_, err = client.Single().ReadRow(ctx, "U", spanner.Key{int64(1)}, []string{"Id"})
	if err == nil {
		t.Fatalf("expected not-found after delete")
	}
}
