// Package compat contains compatibility tests that run against both the
// official Spanner Emulator and mini-spanner. Set SPANNER_HOST to point at the
// target server.
package compat

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	databaseapi "cloud.google.com/go/spanner/admin/database/apiv1"
	"cloud.google.com/go/spanner/admin/database/apiv1/databasepb"
	instanceapi "cloud.google.com/go/spanner/admin/instance/apiv1"
	"cloud.google.com/go/spanner/admin/instance/apiv1/instancepb"

	"cloud.google.com/go/spanner"
)

const (
	testProject  = "test-project"
	testInstance = "compat-instance"
)

var (
	spannerHost string
	setupOnce  sync.Once
)

func TestMain(m *testing.M) {
	spannerHost = getenvDefault("SPANNER_HOST", "localhost:9010")
	os.Setenv("SPANNER_EMULATOR_HOST", spannerHost)
	setupOnce.Do(ensureInstance)
	code := m.Run()
	os.Exit(code)
}

func getenvDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// ensureInstance creates the shared test instance (idempotent).
func ensureInstance() {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	iac, err := instanceapi.NewInstanceAdminClient(ctx)
	if err != nil {
		fmt.Println("[ensureInstance] NewInstanceAdminClient error:", err)
		return
	}
	defer iac.Close()
	op, err := iac.CreateInstance(ctx, &instancepb.CreateInstanceRequest{
		Parent:     "projects/" + testProject,
		InstanceId: testInstance,
		Instance: &instancepb.Instance{
			Config:      "projects/" + testProject + "/instanceConfigs/regional-default",
			DisplayName: "Compat Instance",
			NodeCount:   1,
		},
	})
	if err != nil {
		fmt.Println("[ensureInstance] CreateInstance error:", err)
		return
	}
	if _, err := op.Wait(ctx); err != nil {
		fmt.Println("[ensureInstance] Wait error:", err)
	}
}

// connOpts returns client options that connect to the given host without TLS
// or auth, mirroring how the official client talks to the emulator.
var _ = sync.Once{}

// newDatabase creates a fresh database with the given DDL statements and
// returns its full name plus a cleanup function.
func newDatabase(t *testing.T, statements ...string) (string, func()) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	name := fmt.Sprintf("db-%d-%s", time.Now().UnixNano(), shortID(t.Name()))
	dac, err := databaseapi.NewDatabaseAdminClient(ctx)
	if err != nil {
		t.Fatalf("database admin client: %v", err)
	}
	op, err := dac.CreateDatabase(ctx, &databasepb.CreateDatabaseRequest{
		Parent:          fmt.Sprintf("projects/%s/instances/%s", testProject, testInstance),
		CreateStatement: "CREATE DATABASE `" + name + "`",
		ExtraStatements: statements,
	})
	if err != nil {
		t.Fatalf("create database: %v", err)
	}
	db, err := op.Wait(ctx)
	if err != nil {
		t.Fatalf("create database wait: %v", err)
	}
	cleanup := func() {
		ctx2, cancel2 := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel2()
		_ = dac.DropDatabase(ctx2, &databasepb.DropDatabaseRequest{Database: db.GetName()})
	}
	return db.GetName(), cleanup
}

// newClient opens a Spanner data client for the given database (leader host).
func newClient(t *testing.T, database string) *spanner.Client {
	t.Helper()
	return newClientAt(t, database, spannerHost)
}

// newClientAt opens a Spanner data client against a specific host (for cluster
// tests that hit individual follower nodes).
func newClientAt(t *testing.T, database, host string) *spanner.Client {
	t.Helper()
	prev := os.Getenv("SPANNER_EMULATOR_HOST")
	os.Setenv("SPANNER_EMULATOR_HOST", host)
	defer os.Setenv("SPANNER_EMULATOR_HOST", prev)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c, err := spanner.NewClient(ctx, database)
	if err != nil {
		t.Fatalf("spanner client @ %s: %v", host, err)
	}
	return c
}

func shortID(s string) string {
	if len(s) > 32 {
		return s[len(s)-32:]
	}
	return s
}
