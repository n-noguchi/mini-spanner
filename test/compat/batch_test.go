package compat

import (
	"context"
	"io"
	"testing"

	"cloud.google.com/go/spanner"
	spannerpb "cloud.google.com/go/spanner/apiv1/spannerpb"
)

// TestBatchWrite verifies the streaming BatchWrite RPC applies each mutation
// group atomically and independently.
func TestBatchWrite(t *testing.T) {
	db, cleanup := newDatabase(t, `CREATE TABLE BW (
		Id INT64 NOT NULL,
		V STRING(50)
	) PRIMARY KEY (Id)`)
	defer cleanup()

	client := newClient(t, db)
	defer client.Close()
	ctx := context.Background()

	// Group 0: two rows. Group 1: one row.
	iter := client.BatchWrite(ctx, []*spanner.MutationGroup{
		{
			Mutations: []*spanner.Mutation{
				spanner.Insert("BW", []string{"Id", "V"}, []any{int64(1), "a"}),
				spanner.Insert("BW", []string{"Id", "V"}, []any{int64(2), "b"}),
			},
		},
		{
			Mutations: []*spanner.Mutation{
				spanner.Insert("BW", []string{"Id", "V"}, []any{int64(3), "c"}),
			},
		},
	})
	responses := 0
	if err := iter.Do(func(resp *spannerpb.BatchWriteResponse) error {
		if resp.GetStatus().GetCode() != 0 {
			t.Fatalf("group %v failed: %s", resp.GetIndexes(), resp.GetStatus().GetMessage())
		}
		if resp.GetCommitTimestamp() == nil {
			t.Fatalf("missing commit timestamp for group %v", resp.GetIndexes())
		}
		responses++
		return nil
	}); err != nil && err != io.EOF {
		t.Fatalf("batch write: %v", err)
	}
	if responses != 2 {
		t.Fatalf("want 2 batch responses, got %d", responses)
	}

	// Verify all 3 rows landed.
	qiter := client.Single().Query(ctx, spanner.Statement{SQL: "SELECT Id FROM BW ORDER BY Id"})
	var ids []int64
	_ = qiter.Do(func(r *spanner.Row) error {
		var id int64
		_ = r.Columns(&id)
		ids = append(ids, id)
		return nil
	})
	if len(ids) != 3 || ids[0] != 1 || ids[1] != 2 || ids[2] != 3 {
		t.Fatalf("want ids [1 2 3], got %v", ids)
	}
}

// TestBatchWrite_MixedSuccessAndFailure verifies that a failing group does not
// prevent other groups in the batch from being applied.
func TestBatchWrite_MixedSuccessAndFailure(t *testing.T) {
	db, cleanup := newDatabase(t, `CREATE TABLE BWM (
		Id INT64 NOT NULL
	) PRIMARY KEY (Id)`)
	defer cleanup()

	client := newClient(t, db)
	defer client.Close()
	ctx := context.Background()

	// Pre-insert Id=10 so the second group's INSERT collides (UNIQUE violation).
	_, _ = client.Apply(ctx, []*spanner.Mutation{
		spanner.Insert("BWM", []string{"Id"}, []any{int64(10)}),
	})

	iter := client.BatchWrite(ctx, []*spanner.MutationGroup{
		// Group 0: succeeds.
		{Mutations: []*spanner.Mutation{spanner.Insert("BWM", []string{"Id"}, []any{int64(20)})}},
		// Group 1: fails (duplicate key).
		{Mutations: []*spanner.Mutation{spanner.Insert("BWM", []string{"Id"}, []any{int64(10)})}},
		// Group 2: succeeds.
		{Mutations: []*spanner.Mutation{spanner.Insert("BWM", []string{"Id"}, []any{int64(30)})}},
	})
	okIndexes := map[int32]bool{}
	_ = iter.Do(func(resp *spannerpb.BatchWriteResponse) error {
		for _, idx := range resp.GetIndexes() {
			if resp.GetStatus().GetCode() == 0 {
				okIndexes[idx] = true
			}
		}
		return nil
	})
	if !okIndexes[0] || !okIndexes[2] {
		t.Fatalf("expected groups 0 and 2 to succeed, got %v", okIndexes)
	}
	if okIndexes[1] {
		t.Fatalf("expected group 1 (duplicate key) to fail")
	}

	// 20 and 30 must be readable.
	for _, want := range []int64{20, 30} {
		row, err := client.Single().ReadRow(ctx, "BWM", spanner.Key{want}, []string{"Id"})
		if err != nil {
			t.Fatalf("read %d: %v", want, err)
		}
		var id int64
		_ = row.Columns(&id)
		if id != want {
			t.Fatalf("got %d want %d", id, want)
		}
	}
}
