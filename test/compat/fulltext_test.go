package compat

import (
	"context"
	"testing"

	"cloud.google.com/go/spanner"
)

// TestFullTextSearch_Search verifies TOKENIZE_FULLTEXT + SEARCH work end to end.
func TestFullTextSearch_Search(t *testing.T) {
	db, cleanup := newDatabase(t, `CREATE TABLE Docs (
		Id INT64 NOT NULL,
		Body STRING(MAX),
		Tokens TOKENLIST AS (TOKENIZE_FULLTEXT(Body)) STORED
	) PRIMARY KEY (Id)`)
	defer cleanup()

	client := newClient(t, db)
	defer client.Close()
	ctx := context.Background()

	docs := []struct {
		id  int64
		txt string
	}{
		{1, "The quick brown fox"},
		{2, "A lazy dog sleeps"},
		{3, "Foxes are clever animals"},
	}
	for _, d := range docs {
		_, err := client.Apply(ctx, []*spanner.Mutation{
			spanner.Insert("Docs", []string{"Id", "Body"}, []any{d.id, d.txt}),
		})
		if err != nil {
			t.Fatalf("insert %d: %v", d.id, err)
		}
	}

	// Search for "fox" -> Id=1 (the literal token "fox"). Id=3 has "foxes"
	// which is a different token, so it is not matched (exact token match).
	iter := client.Single().Query(ctx, spanner.Statement{
		SQL: "SELECT Id FROM Docs WHERE SEARCH(Tokens, 'fox') ORDER BY Id",
	})
	var ids []int64
	_ = iter.Do(func(r *spanner.Row) error {
		var id int64
		_ = r.Columns(&id)
		ids = append(ids, id)
		return nil
	})
	if len(ids) != 1 || ids[0] != 1 {
		t.Fatalf("SEARCH 'fox' got %v want [1]", ids)
	}

	// Search for "foxes" -> Id=3.
	iter = client.Single().Query(ctx, spanner.Statement{
		SQL: "SELECT Id FROM Docs WHERE SEARCH(Tokens, 'foxes')",
	})
	ids = nil
	_ = iter.Do(func(r *spanner.Row) error {
		var id int64
		_ = r.Columns(&id)
		ids = append(ids, id)
		return nil
	})
	if len(ids) != 1 || ids[0] != 3 {
		t.Fatalf("SEARCH 'foxes' got %v want [3]", ids)
	}

	// Search for "dog" -> Id=2.
	iter = client.Single().Query(ctx, spanner.Statement{
		SQL: "SELECT Id FROM Docs WHERE SEARCH(Tokens, 'dog')",
	})
	ids = nil
	_ = iter.Do(func(r *spanner.Row) error {
		var id int64
		_ = r.Columns(&id)
		ids = append(ids, id)
		return nil
	})
	if len(ids) != 1 || ids[0] != 2 {
		t.Fatalf("SEARCH 'dog' got %v want [2]", ids)
	}

	// SCORE returns a positive number for a match.
	iter = client.Single().Query(ctx, spanner.Statement{
		SQL: "SELECT SCORE(Tokens, 'quick brown') FROM Docs WHERE Id = 1",
	})
	var score float64
	_ = iter.Do(func(r *spanner.Row) error { _ = r.Columns(&score); return nil })
	if score < 1 {
		t.Fatalf("SCORE expected >=1, got %v", score)
	}
}

// TestFullTextSearch_NoMatch verifies SEARCH returns no rows on miss.
func TestFullTextSearch_NoMatch(t *testing.T) {
	db, cleanup := newDatabase(t, `CREATE TABLE D (
		Id INT64 NOT NULL,
		Body STRING(MAX),
		T TOKENLIST AS (TOKENIZE_FULLTEXT(Body)) STORED
	) PRIMARY KEY (Id)`)
	defer cleanup()

	client := newClient(t, db)
	defer client.Close()
	ctx := context.Background()

	_, _ = client.Apply(ctx, []*spanner.Mutation{
		spanner.Insert("D", []string{"Id", "Body"}, []any{int64(1), "hello world"}),
	})
	iter := client.Single().Query(ctx, spanner.Statement{
		SQL: "SELECT Id FROM D WHERE SEARCH(T, 'nonexistent')",
	})
	count := 0
	_ = iter.Do(func(r *spanner.Row) error { count++; return nil })
	if count != 0 {
		t.Fatalf("SEARCH nonexistent should match nothing, got %d", count)
	}
}
