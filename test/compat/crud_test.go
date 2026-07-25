package compat

import (
	"context"
	"testing"

	"cloud.google.com/go/spanner"
)

// TestMutation_InsertUpdateDelete covers the full mutation lifecycle.
func TestMutation_InsertUpdateDelete(t *testing.T) {
	db, cleanup := newDatabase(t, `CREATE TABLE Singers (
		SingerId INT64 NOT NULL,
		FirstName STRING(100),
		LastName STRING(100)
	) PRIMARY KEY (SingerId)`)
	defer cleanup()

	client := newClient(t, db)
	defer client.Close()
	ctx := context.Background()

	// Insert
	_, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.Insert("Singers", []string{"SingerId", "FirstName", "LastName"},
			[]any{int64(1), "Marc", "Richards"}),
	})
	if err != nil {
		t.Fatalf("insert: %v", err)
	}

	// Read back
	row, err := client.Single().ReadRow(ctx, "Singers", spanner.Key{1},
		[]string{"SingerId", "FirstName", "LastName"})
	if err != nil {
		t.Fatalf("read after insert: %v", err)
	}
	var id int64
	var fn, ln string
	if err := row.Columns(&id, &fn, &ln); err != nil {
		t.Fatalf("columns: %v", err)
	}
	if id != 1 || fn != "Marc" || ln != "Richards" {
		t.Fatalf("got %d %s %s", id, fn, ln)
	}

	// Update
	_, err = client.Apply(ctx, []*spanner.Mutation{
		spanner.Update("Singers", []string{"SingerId", "LastName"},
			[]any{int64(1), "Smith"}),
	})
	if err != nil {
		t.Fatalf("update: %v", err)
	}
	row, _ = client.Single().ReadRow(ctx, "Singers", spanner.Key{1}, []string{"LastName"})
	_ = row.Columns(&ln)
	if ln != "Smith" {
		t.Fatalf("after update, LastName=%s want Smith", ln)
	}

	// InsertOrUpdate
	_, err = client.Apply(ctx, []*spanner.Mutation{
		spanner.InsertOrUpdate("Singers", []string{"SingerId", "FirstName", "LastName"},
			[]any{int64(1), "Marc", "Jones"}),
	})
	if err != nil {
		t.Fatalf("insert_or_update: %v", err)
	}
	row, _ = client.Single().ReadRow(ctx, "Singers", spanner.Key{1}, []string{"LastName"})
	_ = row.Columns(&ln)
	if ln != "Jones" {
		t.Fatalf("after insert_or_update, LastName=%s want Jones", ln)
	}

	// Delete
	_, err = client.Apply(ctx, []*spanner.Mutation{
		spanner.Delete("Singers", spanner.Key{1}),
	})
	if err != nil {
		t.Fatalf("delete: %v", err)
	}
	row, err = client.Single().ReadRow(ctx, "Singers", spanner.Key{1}, []string{"SingerId"})
	if err == nil {
		t.Fatalf("expected not-found after delete")
	}
}

// TestDML_InsertQuery covers DML INSERT and SELECT.
func TestDML_InsertQuery(t *testing.T) {
	db, cleanup := newDatabase(t, `CREATE TABLE Albums (
		SingerId INT64 NOT NULL,
		AlbumId INT64 NOT NULL,
		Title STRING(200)
	) PRIMARY KEY (SingerId, AlbumId)`)
	defer cleanup()

	client := newClient(t, db)
	defer client.Close()
	ctx := context.Background()

	_, err := client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		_, err := txn.Update(ctx, spanner.Statement{
			SQL: "INSERT INTO Albums (SingerId, AlbumId, Title) VALUES (@s, @a, @t)",
			Params: map[string]any{"s": int64(1), "a": int64(10), "t": "Green"},
		})
		return err
	})
	if err != nil {
		t.Fatalf("dml insert: %v", err)
	}

	iter := client.Single().Query(ctx, spanner.Statement{
		SQL: "SELECT SingerId, AlbumId, Title FROM Albums ORDER BY SingerId, AlbumId",
	})
	count := 0
	if err := iter.Do(func(r *spanner.Row) error {
		var s, a int64
		var title string
		if err := r.Columns(&s, &a, &title); err != nil {
			return err
		}
		if s != 1 || a != 10 || title != "Green" {
			t.Fatalf("got %d %d %q", s, a, title)
		}
		count++
		return nil
	}); err != nil {
		t.Fatalf("query: %v", err)
	}
	if count != 1 {
		t.Fatalf("want 1 row, got %d", count)
	}
}

// TestSelect_PointRead verifies WHERE PK = ... filtering.
func TestSelect_PointRead(t *testing.T) {
	db, cleanup := newDatabase(t, `CREATE TABLE K (
		Id INT64 NOT NULL,
		V STRING(50)
	) PRIMARY KEY (Id)`)
	defer cleanup()

	client := newClient(t, db)
	defer client.Close()
	ctx := context.Background()

	for i := int64(1); i <= 3; i++ {
		_, _ = client.Apply(ctx, []*spanner.Mutation{
			spanner.Insert("K", []string{"Id", "V"}, []any{i, "v" + string(rune('0'+i))}),
		})
	}

	row, err := client.Single().ReadRow(ctx, "K", spanner.Key{int64(2)}, []string{"Id", "V"})
	if err != nil {
		t.Fatalf("point read: %v", err)
	}
	var id int64
	var v string
	_ = row.Columns(&id, &v)
	if id != 2 {
		t.Fatalf("got id %d want 2", id)
	}
}
