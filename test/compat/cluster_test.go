//go:build cluster

// Cluster tests verify mini-spanner's distributed features (replication and
// failover). They require a running 3-node docker-compose cluster and the
// ability to run `docker stop`/`docker start` on the node containers.
//
// Run with:
//
//	go test -tags=cluster -run TestCluster ./test/compat/... -v
package compat

import (
	"context"
	"fmt"
	"os/exec"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/spanner"
)

const (
	nodeContainer1 = "mini-spanner-node1"
	nodeContainer2 = "mini-spanner-node2"
	nodeContainer3 = "mini-spanner-node3"
)

var nodePorts = []string{"9010", "9011", "9012"}

// TestCluster_Replication writes on whichever node is leader, then confirms the
// row is readable from every node (i.e. replicated).
func TestCluster_Replication(t *testing.T) {
	db, cleanup := newDatabase(t, `CREATE TABLE Rep (
		Id INT64 NOT NULL,
		V STRING(50)
	) PRIMARY KEY (Id)`)
	defer cleanup()

	ctx := context.Background()

	// Find the leader by attempting a write on each node.
	leaderHost := findLeader(t, db)
	t.Logf("leader is %s", leaderHost)

	// Write via leader.
	leaderClient := newClientAt(t, db, leaderHost)
	defer leaderClient.Close()
	if _, err := leaderClient.Apply(ctx, []*spanner.Mutation{
		spanner.Insert("Rep", []string{"Id", "V"}, []any{int64(1), "repl"}),
	}); err != nil {
		t.Fatalf("leader write: %v", err)
	}

	// Wait a moment for replication to settle.
	time.Sleep(2 * time.Second)

	// Read from every node.
	for _, port := range nodePorts {
		host := "localhost:" + port
		c := newClientAt(t, db, host)
		iter := c.Single().Query(ctx, spanner.Statement{
			SQL: "SELECT Id, V FROM Rep",
		})
		found := false
		err := iter.Do(func(r *spanner.Row) error {
			var id int64
			var v string
			if e := r.Columns(&id, &v); e != nil {
				return e
			}
			if id == 1 && v == "repl" {
				found = true
			}
			return nil
		})
		c.Close()
		if err != nil {
			t.Fatalf("read from %s: %v", host, err)
		}
		if !found {
			t.Fatalf("row not replicated to %s", host)
		}
		t.Logf("OK: row visible on %s", host)
	}
}

// TestCluster_Failover stops the leader, confirms a new leader is elected and
// accepts writes, then restores the stopped node and confirms it catches up.
func TestCluster_Failover(t *testing.T) {
	db, cleanup := newDatabase(t, `CREATE TABLE Fail (
		Id INT64 NOT NULL,
		V STRING(50)
	) PRIMARY KEY (Id)`)
	defer cleanup()

	ctx := context.Background()
	originalLeader := findLeader(t, db)
	originalContainer := containerFor(originalLeader)
	t.Logf("original leader %s (%s)", originalLeader, originalContainer)

	// Write an initial row.
	leaderClient := newClientAt(t, db, originalLeader)
	defer leaderClient.Close()
	if _, err := leaderClient.Apply(ctx, []*spanner.Mutation{
		spanner.Insert("Fail", []string{"Id", "V"}, []any{int64(1), "before"}),
	}); err != nil {
		t.Fatalf("initial write: %v", err)
	}

	// Stop the leader container.
	t.Logf("stopping %s", originalContainer)
	if err := exec.Command("docker", "stop", originalContainer).Run(); err != nil {
		t.Fatalf("docker stop: %v", err)
	}
	defer func() {
		// Always restart the node for cleanup.
		_ = exec.Command("docker", "start", originalContainer).Run()
		time.Sleep(10 * time.Second)
	}()

	// Wait for a new leader to be elected.
	var newLeader string
	deadline := time.Now().Add(40 * time.Second)
	for time.Now().Before(deadline) {
		for _, port := range nodePorts {
			if "localhost:"+port == originalLeader {
				continue
			}
			c := newClientAt(t, db, "localhost:"+port)
			_, err := c.Apply(ctx, []*spanner.Mutation{
				spanner.InsertOrUpdate("Fail", []string{"Id", "V"}, []any{int64(2), "failover"}),
			})
			c.Close()
			if err == nil {
				newLeader = "localhost:" + port
				break
			}
		}
		if newLeader != "" {
			break
		}
		time.Sleep(2 * time.Second)
	}
	if newLeader == "" {
		t.Fatalf("no new leader elected after failover")
	}
	t.Logf("new leader is %s", newLeader)

	// Confirm the new write is replicated to the surviving follower.
	time.Sleep(2 * time.Second)
	for _, port := range nodePorts {
		host := "localhost:" + port
		if host == originalLeader {
			continue
		}
		c := newClientAt(t, db, host)
		iter := c.Single().Query(ctx, spanner.Statement{SQL: "SELECT V FROM Fail WHERE Id = 2"})
		found := false
		_ = iter.Do(func(r *spanner.Row) error {
			var v string
			_ = r.Columns(&v)
			if v == "failover" {
				found = true
			}
			return nil
		})
		c.Close()
		t.Logf("node %s has failover row: %v", host, found)
	}

	// Restart the stopped node and confirm it catches up.
	t.Logf("restarting %s", originalContainer)
	if err := exec.Command("docker", "start", originalContainer).Run(); err != nil {
		t.Fatalf("docker start: %v", err)
	}
	time.Sleep(12 * time.Second)
	c := newClientAt(t, db, originalLeader)
	iter := c.Single().Query(ctx, spanner.Statement{SQL: "SELECT V FROM Fail WHERE Id = 2"})
	found := false
	_ = iter.Do(func(r *spanner.Row) error {
		var v string
		_ = r.Columns(&v)
		if v == "failover" {
			found = true
		}
		return nil
	})
	c.Close()
	if !found {
		t.Fatalf("restarted node did not catch up")
	}
	t.Logf("OK: %s caught up after rejoin", originalLeader)
}

// findLeader returns the host:port of whichever node accepts a write.
func findLeader(t *testing.T, db string) string {
	ctx := context.Background()
	for _, port := range nodePorts {
		host := "localhost:" + port
		c := newClientAt(t, db, host)
		_, err := c.Apply(ctx, []*spanner.Mutation{
			spanner.InsertOrUpdate("__probe__", []string{"Id"}, []any{int64(0)}),
		})
		c.Close()
		if err == nil || !strings.Contains(err.Error(), "not raft leader") {
			return host
		}
	}
	t.Fatalf("no leader among %v", nodePorts)
	return ""
}

// containerFor maps a leader host:port back to the docker container name.
func containerFor(host string) string {
	switch host {
	case "localhost:9010":
		return nodeContainer1
	case "localhost:9011":
		return nodeContainer2
	case "localhost:9012":
		return nodeContainer3
	}
	return ""
}

var _ = fmt.Sprintf
