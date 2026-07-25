package compat

import (
	"context"
	"testing"

	"cloud.google.com/go/spanner"
)

// TestGraph_Traverse creates a property graph (Singer -> Album via an edge
// table), inserts nodes and edges, then traverses via GRAPH_TABLE(MATCH ...).
func TestGraph_Traverse(t *testing.T) {
	db, cleanup := newDatabase(t,
		`CREATE TABLE GSinger (
			SingerId INT64 NOT NULL,
			FirstName STRING(100)
		) PRIMARY KEY (SingerId)`,
		`CREATE TABLE GAlbum (
			SingerId INT64 NOT NULL,
			AlbumId INT64 NOT NULL,
			Title STRING(100)
		) PRIMARY KEY (SingerId, AlbumId)`,
		`CREATE PROPERTY GRAPH MusicGraph
		NODE TABLES (GSinger LABEL Singer, GAlbum LABEL Album)
		EDGE TABLES (
			GAlbum LABEL HasAlbum
			SOURCE KEY (SingerId) REFERENCES GSinger(SingerId)
			DESTINATION KEY (SingerId) REFERENCES GSinger(SingerId)
		)`)
	defer cleanup()

	client := newClient(t, db)
	defer client.Close()
	ctx := context.Background()

	// Seed a singer and two albums.
	_, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.Insert("GSinger", []string{"SingerId", "FirstName"}, []any{int64(1), "Marc"}),
		spanner.Insert("GAlbum", []string{"SingerId", "AlbumId", "Title"}, []any{int64(1), int64(10), "Green"}),
		spanner.Insert("GAlbum", []string{"SingerId", "AlbumId", "Title"}, []any{int64(1), int64(11), "Blue"}),
	})
	if err != nil {
		t.Fatalf("seed: %v", err)
	}

	q := spanner.Statement{
		SQL: `SELECT SingerFirstName, AlbumTitle
		      FROM GRAPH_TABLE(MusicGraph
		        MATCH (s:Singer)-[a:HasAlbum]->()
		        RETURN s.FirstName AS SingerFirstName, a.Title AS AlbumTitle
		      )
		      ORDER BY AlbumTitle`,
	}
	iter := client.Single().Query(ctx, q)
	type row struct{ singer, album string }
	var got []row
	if err := iter.Do(func(r *spanner.Row) error {
		var s, a string
		if err := r.Columns(&s, &a); err != nil {
			return err
		}
		got = append(got, row{s, a})
		return nil
	}); err != nil {
		t.Fatalf("graph query: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("want 2 graph rows, got %d (%v)", len(got), got)
	}
	if got[0].singer != "Marc" || got[0].album != "Blue" {
		t.Fatalf("row0 got %+v want Marc/Blue", got[0])
	}
	if got[1].singer != "Marc" || got[1].album != "Green" {
		t.Fatalf("row1 got %+v want Marc/Green", got[1])
	}
}
