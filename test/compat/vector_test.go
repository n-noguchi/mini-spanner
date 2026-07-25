package compat

import (
	"context"
	"testing"

	"cloud.google.com/go/spanner"
)

// TestVectorSearch_NearestNeighbors inserts rows with ARRAY<FLOAT32> embeddings
// and retrieves the k nearest by EUCLIDEAN_DISTANCE.
func TestVectorSearch_NearestNeighbors(t *testing.T) {
	db, cleanup := newDatabase(t,
		`CREATE TABLE Items (
			Id INT64 NOT NULL,
			Embedding ARRAY<FLOAT32>
		) PRIMARY KEY (Id)`)
	defer cleanup()

	client := newClient(t, db)
	defer client.Close()
	ctx := context.Background()

	rows := []struct {
		id int64
		v  []float32
	}{
		{1, []float32{1.0, 0.0, 0.0}},
		{2, []float32{0.0, 1.0, 0.0}},
		{3, []float32{0.9, 0.1, 0.0}},
		{4, []float32{0.0, 0.0, 1.0}},
	}
	for _, r := range rows {
		_, err := client.Apply(ctx, []*spanner.Mutation{
			spanner.Insert("Items", []string{"Id", "Embedding"}, []any{r.id, r.v}),
		})
		if err != nil {
			t.Fatalf("insert %d: %v", r.id, err)
		}
	}

	// Query for items nearest to [1,0,0]. Expect Id=1 (distance 0) then Id=3.
	q := spanner.Statement{
		SQL: `SELECT Id
		      FROM Items
		      ORDER BY EUCLIDEAN_DISTANCE(Embedding, @q)
		      LIMIT 2`,
		Params: map[string]any{"q": []float32{1.0, 0.0, 0.0}},
	}
	iter := client.Single().Query(ctx, q)
	var ids []int64
	if err := iter.Do(func(r *spanner.Row) error {
		var id int64
		if err := r.Columns(&id); err != nil {
			return err
		}
		ids = append(ids, id)
		return nil
	}); err != nil {
		t.Fatalf("query: %v", err)
	}
	if len(ids) != 2 {
		t.Fatalf("want 2 rows, got %v", ids)
	}
	if ids[0] != 1 {
		t.Fatalf("nearest should be Id=1, got %d", ids[0])
	}
	if ids[1] != 3 {
		t.Fatalf("second nearest should be Id=3, got %d", ids[1])
	}
}

// TestVectorSearch_DistanceFunctions exercises COSINE_DISTANCE and DOT_PRODUCT.
func TestVectorSearch_DistanceFunctions(t *testing.T) {
	db, cleanup := newDatabase(t, `CREATE TABLE V (
		Id INT64 NOT NULL,
		E ARRAY<FLOAT32>
	) PRIMARY KEY (Id)`)
	defer cleanup()

	client := newClient(t, db)
	defer client.Close()
	ctx := context.Background()

	_, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.Insert("V", []string{"Id", "E"}, []any{int64(1), []float32{1, 2, 3}}),
	})
	if err != nil {
		t.Fatalf("insert: %v", err)
	}

	for _, fn := range []string{"COSINE_DISTANCE", "DOT_PRODUCT"} {
		q := spanner.Statement{
			SQL:    "SELECT " + fn + "(E, @q) FROM V WHERE Id = 1",
			Params: map[string]any{"q": []float32{1, 2, 3}},
		}
		iter := client.Single().Query(ctx, q)
		var got float64
		if err := iter.Do(func(r *spanner.Row) error {
			var v float64
			_ = r.Columns(&v)
			got = v
			return nil
		}); err != nil {
			t.Fatalf("%s query: %v", fn, err)
		}
		t.Logf("%s([1,2,3],[1,2,3]) = %v", fn, got)
	}
}
