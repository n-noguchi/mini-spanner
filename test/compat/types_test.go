package compat

import (
	"context"
	"testing"
	"time"

	"cloud.google.com/go/spanner"
)

// TestTypes_Scalar covers the round-trip of scalar Spanner types.
func TestTypes_Scalar(t *testing.T) {
	db, cleanup := newDatabase(t, `CREATE TABLE T (
		Id INT64 NOT NULL,
		I INT64,
		S STRING(100),
		B BOOL,
		F FLOAT64,
		By BYTES(100)
	) PRIMARY KEY (Id)`)
	defer cleanup()

	client := newClient(t, db)
	defer client.Close()
	ctx := context.Background()

	wantBytes := []byte{1, 2, 3, 0xFF}
	_, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.Insert("T", []string{"Id", "I", "S", "B", "F", "By"},
			[]any{int64(1), int64(42), "hello", true, 3.14, wantBytes}),
	})
	if err != nil {
		t.Fatalf("insert: %v", err)
	}

	row, err := client.Single().ReadRow(ctx, "T", spanner.Key{int64(1)},
		[]string{"Id", "I", "S", "B", "F", "By"})
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	var id, i int64
	var s string
	var b bool
	var f float64
	var by []byte
	if err := row.Columns(&id, &i, &s, &b, &f, &by); err != nil {
		t.Fatalf("columns: %v", err)
	}
	if id != 1 || i != 42 || s != "hello" || !b || f < 3.13 || f > 3.15 {
		t.Fatalf("got %d %d %q %v %f", id, i, s, b, f)
	}
	if string(by) != string(wantBytes) {
		t.Fatalf("bytes got %v want %v", by, wantBytes)
	}
}

// TestTypes_Array covers ARRAY<INT64> and ARRAY<STRING>.
func TestTypes_Array(t *testing.T) {
	db, cleanup := newDatabase(t, `CREATE TABLE A (
		Id INT64 NOT NULL,
		Ints ARRAY<INT64>,
		Strs ARRAY<STRING(20)>
	) PRIMARY KEY (Id)`)
	defer cleanup()

	client := newClient(t, db)
	defer client.Close()
	ctx := context.Background()

	wantInts := []int64{1, 2, 3}
	wantStrs := []string{"a", "b", "c"}
	_, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.Insert("A", []string{"Id", "Ints", "Strs"}, []any{int64(1), wantInts, wantStrs}),
	})
	if err != nil {
		t.Fatalf("insert: %v", err)
	}

	row, err := client.Single().ReadRow(ctx, "A", spanner.Key{int64(1)}, []string{"Ints", "Strs"})
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	var gotInts []int64
	var gotStrs []string
	_ = row.Columns(&gotInts, &gotStrs)
	if len(gotInts) != len(wantInts) {
		t.Fatalf("ints len got %d want %d", len(gotInts), len(wantInts))
	}
	for i := range wantInts {
		if gotInts[i] != wantInts[i] {
			t.Fatalf("ints[%d] got %d want %d", i, gotInts[i], wantInts[i])
		}
	}
	if len(gotStrs) != len(wantStrs) {
		t.Fatalf("strs len got %d want %d", len(gotStrs), len(wantStrs))
	}
}

// TestTypes_Null verifies NULL values round-trip.
func TestTypes_Null(t *testing.T) {
	db, cleanup := newDatabase(t, `CREATE TABLE N (
		Id INT64 NOT NULL,
		S STRING(50)
	) PRIMARY KEY (Id)`)
	defer cleanup()

	client := newClient(t, db)
	defer client.Close()
	ctx := context.Background()

	_, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.Insert("N", []string{"Id", "S"}, []any{int64(1), spanner.NullString{Valid: false}}),
	})
	if err != nil {
		t.Fatalf("insert null: %v", err)
	}
	row, _ := client.Single().ReadRow(ctx, "N", spanner.Key{int64(1)}, []string{"S"})
	var ns spanner.NullString
	_ = row.Columns(&ns)
	if ns.Valid {
		t.Fatalf("expected NULL, got %q", ns.String())
	}

	// Non-null
	_, _ = client.Apply(ctx, []*spanner.Mutation{
		spanner.Insert("N", []string{"Id", "S"}, []any{int64(2), spanner.NullString{StringVal: "x", Valid: true}}),
	})
	row, _ = client.Single().ReadRow(ctx, "N", spanner.Key{int64(2)}, []string{"S"})
	_ = row.Columns(&ns)
	if !ns.Valid || ns.String() != "x" {
		t.Fatalf("expected x, got %+v", ns)
	}
}

// TestTypes_Timestamp verifies TIMESTAMP round-trip (stored as RFC3339 text).
func TestTypes_Timestamp(t *testing.T) {
	db, cleanup := newDatabase(t, `CREATE TABLE TS (
		Id INT64 NOT NULL,
		Ts TIMESTAMP
	) PRIMARY KEY (Id)`)
	defer cleanup()

	client := newClient(t, db)
	defer client.Close()
	ctx := context.Background()

	want := time.Date(2025, 7, 25, 10, 0, 0, 0, time.UTC)
	_, err := client.Apply(ctx, []*spanner.Mutation{
		spanner.Insert("TS", []string{"Id", "Ts"}, []any{int64(1), want}),
	})
	if err != nil {
		t.Fatalf("insert ts: %v", err)
	}
	row, err := client.Single().ReadRow(ctx, "TS", spanner.Key{int64(1)}, []string{"Ts"})
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	var got time.Time
	_ = row.Columns(&got)
	if got.Year() != 2025 || got.Month() != 7 || got.Day() != 25 {
		t.Fatalf("ts got %v want %v", got, want)
	}
}
