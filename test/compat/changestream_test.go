package compat

import (
	"context"
	"testing"

	"cloud.google.com/go/spanner"
)

// TestChangeStream_ForAll verifies a whole-database change stream captures an
// INSERT and the READ_<stream>(...) TVF returns the change record.
func TestChangeStream_ForAll(t *testing.T) {
	db, cleanup := newDatabase(t,
		`CREATE TABLE Singers (
			SingerId INT64 NOT NULL,
			FirstName STRING(100)
		) PRIMARY KEY (SingerId)`,
		`CREATE CHANGE STREAM SingerStream FOR ALL`)
	defer cleanup()

	client := newClient(t, db)
	defer client.Close()
	ctx := context.Background()

	_, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.Insert("Singers", []string{"SingerId", "FirstName"},
			[]any{int64(7), "Recorded"}),
	})
	if err != nil {
		t.Fatalf("insert: %v", err)
	}

	iter := client.Single().Query(ctx, spanner.Statement{
		SQL: "SELECT table_name, mod_type FROM READ_SingerStream(NULL, NULL, NULL, NULL)",
	})
	count := 0
	if err := iter.Do(func(r *spanner.Row) error {
		var tbl, mod string
		if err := r.Columns(&tbl, &mod); err != nil {
			return err
		}
		if tbl != "Singers" {
			t.Errorf("table_name got %q want Singers", tbl)
		}
		if mod != "INSERT" {
			t.Errorf("mod_type got %q want INSERT", mod)
		}
		count++
		return nil
	}); err != nil {
		t.Fatalf("read change stream: %v", err)
	}
	if count == 0 {
		t.Fatalf("no change records captured")
	}
}

// TestChangeStream_TableSpecific verifies a stream scoped to one table.
func TestChangeStream_TableSpecific(t *testing.T) {
	db, cleanup := newDatabase(t,
		`CREATE TABLE T1 (Id INT64 NOT NULL) PRIMARY KEY (Id)`,
		`CREATE TABLE T2 (Id INT64 NOT NULL) PRIMARY KEY (Id)`,
		`CREATE CHANGE STREAM OnlyT1 FOR T1`)
	defer cleanup()

	client := newClient(t, db)
	defer client.Close()
	ctx := context.Background()

	_, _ = client.Apply(ctx, []*spanner.Mutation{
		spanner.Insert("T1", []string{"Id"}, []any{int64(1)}),
		spanner.Insert("T2", []string{"Id"}, []any{int64(1)}),
	})

	iter := client.Single().Query(ctx, spanner.Statement{
		SQL: "SELECT table_name FROM READ_OnlyT1(NULL, NULL, NULL, NULL)",
	})
	tables := map[string]int{}
	_ = iter.Do(func(r *spanner.Row) error {
		var t string
		_ = r.Columns(&t)
		tables[t]++
		return nil
	})
	if tables["T1"] == 0 {
		t.Fatalf("expected T1 in change stream, got %v", tables)
	}
	if tables["T2"] > 0 {
		t.Fatalf("T2 should not appear in T1-only stream, got %v", tables)
	}
}
