package compat

import (
	"context"
	"testing"

	"cloud.google.com/go/spanner"
)

// TestInterleave_CascadeDelete verifies that deleting a parent row removes its
// interleaved child rows when ON DELETE CASCADE is declared.
func TestInterleave_CascadeDelete(t *testing.T) {
	db, cleanup := newDatabase(t,
		`CREATE TABLE Singers (
			SingerId INT64 NOT NULL,
			FirstName STRING(100)
		) PRIMARY KEY (SingerId)`,
		`CREATE TABLE Albums (
			SingerId INT64 NOT NULL,
			AlbumId INT64 NOT NULL,
			Title STRING(200)
		) PRIMARY KEY (SingerId, AlbumId),
		INTERLEAVE IN PARENT Singers ON DELETE CASCADE`)
	defer cleanup()

	client := newClient(t, db)
	defer client.Close()
	ctx := context.Background()

	// Insert parent + two children.
	_, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.Insert("Singers", []string{"SingerId", "FirstName"}, []any{int64(1), "Marc"}),
		spanner.Insert("Albums", []string{"SingerId", "AlbumId", "Title"}, []any{int64(1), int64(10), "Green"}),
		spanner.Insert("Albums", []string{"SingerId", "AlbumId", "Title"}, []any{int64(1), int64(11), "Blue"}),
	})
	if err != nil {
		t.Fatalf("seed: %v", err)
	}

	// Sanity: read children.
	iter := client.Single().Read(ctx, "Albums", spanner.AllKeys(), []string{"AlbumId"})
	count := 0
	_ = iter.Do(func(r *spanner.Row) error { count++; return nil })
	if count != 2 {
		t.Fatalf("want 2 albums before delete, got %d", count)
	}

	// Delete parent via Mutation.
	_, err = client.Apply(ctx, []*spanner.Mutation{
		spanner.Delete("Singers", spanner.Key{int64(1)}),
	})
	if err != nil {
		t.Fatalf("delete parent: %v", err)
	}

	// Children must be gone (cascade).
	iter = client.Single().Read(ctx, "Albums", spanner.AllKeys(), []string{"AlbumId"})
	count = 0
	_ = iter.Do(func(r *spanner.Row) error { count++; return nil })
	if count != 0 {
		t.Fatalf("want 0 albums after cascade delete, got %d", count)
	}

	// Parent must be gone too.
	_, err = client.Single().ReadRow(ctx, "Singers", spanner.Key{int64(1)}, []string{"SingerId"})
	if err == nil {
		t.Fatalf("parent should be deleted")
	}
}

// TestInterleave_CascadeDelete_DML verifies cascade also works via DML DELETE.
func TestInterleave_CascadeDelete_DML(t *testing.T) {
	db, cleanup := newDatabase(t,
		`CREATE TABLE P (
			Id INT64 NOT NULL
		) PRIMARY KEY (Id)`,
		`CREATE TABLE C (
			Id INT64 NOT NULL,
			Cid INT64 NOT NULL
		) PRIMARY KEY (Id, Cid),
		INTERLEAVE IN PARENT P ON DELETE CASCADE`)
	defer cleanup()

	client := newClient(t, db)
	defer client.Close()
	ctx := context.Background()

	_, _ = client.Apply(ctx, []*spanner.Mutation{
		spanner.Insert("P", []string{"Id"}, []any{int64(7)}),
		spanner.Insert("C", []string{"Id", "Cid"}, []any{int64(7), int64(1)}),
		spanner.Insert("C", []string{"Id", "Cid"}, []any{int64(7), int64(2)}),
	})

	_, err := client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		_, err := txn.Update(ctx, spanner.Statement{SQL: "DELETE FROM P WHERE Id = 7"})
		return err
	})
	if err != nil {
		t.Fatalf("dml delete parent: %v", err)
	}

	iter := client.Single().Read(ctx, "C", spanner.AllKeys(), []string{"Cid"})
	count := 0
	_ = iter.Do(func(r *spanner.Row) error { count++; return nil })
	if count != 0 {
		t.Fatalf("want 0 children after DML cascade, got %d", count)
	}
}

// TestInterleave_NoAction verifies that without CASCADE, children are NOT removed.
func TestInterleave_NoAction(t *testing.T) {
	db, cleanup := newDatabase(t,
		`CREATE TABLE P2 (
			Id INT64 NOT NULL
		) PRIMARY KEY (Id)`,
		`CREATE TABLE C2 (
			Id INT64 NOT NULL,
			Cid INT64 NOT NULL
		) PRIMARY KEY (Id, Cid),
		INTERLEAVE IN PARENT P2 ON DELETE NO ACTION`)
	defer cleanup()

	client := newClient(t, db)
	defer client.Close()
	ctx := context.Background()

	_, _ = client.Apply(ctx, []*spanner.Mutation{
		spanner.Insert("P2", []string{"Id"}, []any{int64(1)}),
		spanner.Insert("C2", []string{"Id", "Cid"}, []any{int64(1), int64(1)}),
	})

	_, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.Delete("P2", spanner.Key{int64(1)}),
	})
	if err != nil {
		t.Fatalf("delete parent (no action): %v", err)
	}

	// Child must still be present.
	iter := client.Single().Read(ctx, "C2", spanner.AllKeys(), []string{"Cid"})
	count := 0
	_ = iter.Do(func(r *spanner.Row) error { count++; return nil })
	if count != 1 {
		t.Fatalf("want 1 child retained (no cascade), got %d", count)
	}
}
