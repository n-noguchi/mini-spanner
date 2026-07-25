// Package raftnode provides the Raft consensus layer that replicates all writes
// across the mini-spanner cluster. Each node applies the same ordered log of
// commands to its local SQLite store.
package raftnode

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"

	"mini-spanner/internal/store"
)

// CommandType identifies a replicated operation.
type CommandType string

const (
	CmdCreateInstance CommandType = "create_instance"
	CmdDeleteInstance CommandType = "delete_instance"
	CmdCreateDatabase CommandType = "create_database"
	CmdDropDatabase   CommandType = "drop_database"
	CmdApplyDDL       CommandType = "apply_ddl"
	CmdApplyMutations CommandType = "apply_mutations"
	CmdExecuteDML     CommandType = "execute_dml"
)

// Command is the unit replicated through the Raft log.
type Command struct {
	Type    CommandType     `json:"type"`
	Payload json.RawMessage `json:"payload"`
}

// ApplyResult carries the outcome of applying a command.
type ApplyResult struct {
	RowsAffected int64  `json:"rows_affected,omitempty"`
	Error        string `json:"error,omitempty"`
}

// ---- Payloads ----

type CreateInstancePayload struct {
	Name        string `json:"name"`
	Config      string `json:"config"`
	DisplayName string `json:"display_name"`
	CreatedAt   string `json:"created_at"`
}

type CreateDatabasePayload struct {
	FullName   string   `json:"full_name"`
	Instance   string   `json:"instance"`
	Dialect    string   `json:"dialect"`
	CreatedAt  string   `json:"created_at"`
	ExtraDDL   []string `json:"extra_ddl,omitempty"`
}

type ApplyDDLPayload struct {
	Database   string   `json:"database"`
	Statements []string `json:"statements"`
}

// NamedArg is one named SQL parameter, with its value serialised as JSON in the
// SQLite storage representation (so it is deterministic across nodes).
type NamedArg struct {
	Name    string          `json:"name"`
	Value   json.RawMessage `json:"value"`
	IsBytes bool            `json:"is_bytes,omitempty"`
}

// StatementSpec is one parameterised SQL statement to be replayed on every node.
type StatementSpec struct {
	SQL  string     `json:"sql"`
	Args []NamedArg `json:"args"`
}

// ExecuteStatementsPayload carries DML/mutation-derived SQL statements.
type ExecuteStatementsPayload struct {
	Database        string             `json:"database"`
	Statements      []StatementSpec    `json:"statements"`
	ChangeRecords   []ChangeRecordSpec `json:"change_records,omitempty"`
	CommitTimestamp string             `json:"commit_timestamp,omitempty"`
	TransactionID   string             `json:"transaction_id,omitempty"`
}

// ChangeRecordSpec describes one row change to be recorded into change-stream
// internal tables. Values are JSON-encoded SQLite storage values.
type ChangeRecordSpec struct {
	Table      string            `json:"table"`
	ModType    string            `json:"mod_type"` // INSERT|UPDATE|DELETE
	PrimaryKey map[string]string `json:"primary_key"`
	OldValues  map[string]string `json:"old_values,omitempty"`
	NewValues  map[string]string `json:"new_values,omitempty"`
}

// ---- FSM ----

// FSM applies commands to the local store.
type FSM struct {
	store    *store.Store
	mu       sync.Mutex
	executor Executor
}

// NewFSM constructs a FSM backed by the given store.
func NewFSM(s *store.Store) *FSM {
	return &FSM{store: s}
}

// Apply is invoked once a log entry is committed.
func (f *FSM) Apply(l *raft.Log) interface{} {
	var cmd Command
	if err := json.Unmarshal(l.Data, &cmd); err != nil {
		return ApplyResult{Error: err.Error()}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	res, err := f.applyCommand(cmd)
	if err != nil {
		return ApplyResult{Error: err.Error()}
	}
	return res
}

func (f *FSM) applyCommand(cmd Command) (ApplyResult, error) {
	switch cmd.Type {
	case CmdCreateInstance:
		var p CreateInstancePayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return ApplyResult{}, err
		}
		err := f.store.CreateInstance(store.Instance{
			Name: p.Name, Config: p.Config, DisplayName: p.DisplayName, CreatedAt: p.CreatedAt,
		})
		return ApplyResult{Error: errToString(err)}, err
	case CmdDeleteInstance:
		var p struct{ Name string `json:"name"` }
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return ApplyResult{}, err
		}
		err := f.store.DeleteInstance(p.Name)
		return ApplyResult{Error: errToString(err)}, err
	case CmdCreateDatabase:
		var p CreateDatabasePayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return ApplyResult{}, err
		}
		d, err := f.store.CreateDatabase(p.FullName, p.Instance, p.Dialect)
		if err != nil {
			return ApplyResult{Error: err.Error()}, err
		}
		if err := f.store.RecordDatabase(p.FullName, p.Instance, p.Dialect, p.CreatedAt); err != nil {
			return ApplyResult{Error: err.Error()}, err
		}
		if len(p.ExtraDDL) > 0 {
			if err := d.ApplyDDL(p.ExtraDDL); err != nil {
				return ApplyResult{Error: err.Error()}, err
			}
		}
		return ApplyResult{}, nil
	case CmdDropDatabase:
		var p struct{ Name string `json:"name"` }
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return ApplyResult{}, err
		}
		err := f.store.DropDatabase(p.Name)
		return ApplyResult{Error: errToString(err)}, err
	case CmdApplyDDL:
		var p ApplyDDLPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return ApplyResult{}, err
		}
		d, err := f.store.GetDatabase(p.Database)
		if err != nil {
			return ApplyResult{Error: err.Error()}, err
		}
		if d == nil {
			return ApplyResult{Error: "database not found: " + p.Database}, fmt.Errorf("database not found: %s", p.Database)
		}
		if err := d.ApplyDDL(p.Statements); err != nil {
			return ApplyResult{Error: err.Error()}, err
		}
		return ApplyResult{}, nil
	}
	// DML / Mutations are applied via the engine on the leader and replayed on
	// followers by re-running the same SQL/mutation batch. These commands are
	// handled by a dedicated executor injected at Node creation time (see
	// executor.go).
	if f.executor != nil {
		res := f.executor.Apply(cmd)
		if res.Error != "" {
			return res, errors.New(res.Error)
		}
		return res, nil
	}
	return ApplyResult{Error: "no executor for command " + string(cmd.Type)}, fmt.Errorf("no executor for command %s", cmd.Type)
}

func errToString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// Snapshot streams a tarball of the data directory.
func (f *FSM) Snapshot() (raft.FSMSnapshot, error) {
	return &storeSnapshot{store: f.store}, nil
}

// Restore replaces local data with the incoming snapshot.
func (f *FSM) Restore(rc io.ReadCloser) error {
	defer rc.Close()
	return f.store.RestoreFrom(rc)
}

type storeSnapshot struct {
	store *store.Store
}

func (s *storeSnapshot) Persist(sink raft.SnapshotSink) error {
	if err := s.store.SnapshotTo(sink); err != nil {
		_ = sink.Cancel()
		return err
	}
	return sink.Close()
}

func (s *storeSnapshot) Release() {}

// ---- Node ----

// Node wraps a raft.Raft instance with its store and executor.
type Node struct {
	r        *raft.Raft
	store    *store.Store
	fsm      *FSM
	config   NodeConfig
}

// NodeConfig configures a Raft node.
type NodeConfig struct {
	NodeID    string
	DataDir   string
	RaftAddr  string // host:port for raft transport
	Peers     []string // full raft addresses (including self), for bootstrap
	Bootstrap bool   // true if this node may bootstrap the cluster
}

// NewNode creates and starts a Raft node.
func NewNode(cfg NodeConfig, s *store.Store) (*Node, error) {
	if cfg.NodeID == "" {
		return nil, errors.New("node id required")
	}
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, err
	}
	fsm := NewFSM(s)

	// Raft transport.
	addr, err := net.ResolveTCPAddr("tcp", cfg.RaftAddr)
	if err != nil {
		return nil, err
	}
	transport, err := raft.NewTCPTransport(cfg.RaftAddr, addr, 3, 10*time.Second, os.Stderr)
	if err != nil {
		return nil, err
	}

	// Stable storage (BoltDB).
	snapshotsDir := filepath.Join(cfg.DataDir, "snapshots")
	if err := os.MkdirAll(snapshotsDir, 0o755); err != nil {
		return nil, err
	}
	storeLog, err := raftboltdb.NewBoltStore(filepath.Join(cfg.DataDir, "raft.db"))
	if err != nil {
		return nil, err
	}
	snapshotStore, err := raft.NewFileSnapshotStore(snapshotsDir, 3, hclog.NewNullLogger().StandardWriter(&hclog.StandardLoggerOptions{}))
	if err != nil {
		return nil, err
	}

	rc := raft.DefaultConfig()
	rc.LocalID = raft.ServerID(cfg.NodeID)
	rc.Logger = hclog.New(&hclog.LoggerOptions{
		Name:  "raft",
		Level: hclog.Warn,
	})
	rc.SnapshotThreshold = 1024
	rc.SnapshotInterval = 30 * time.Second

	r, err := raft.NewRaft(rc, fsm, storeLog, storeLog, snapshotStore, transport)
	if err != nil {
		return nil, err
	}
	n := &Node{r: r, store: s, fsm: fsm, config: cfg}
	// Bootstrap if this node is allowed and cluster is not yet configured.
	if cfg.Bootstrap && len(cfg.Peers) > 0 {
		servers := make([]raft.Server, 0, len(cfg.Peers))
		for _, p := range cfg.Peers {
			// Derive server id from address to keep it deterministic across nodes.
			servers = append(servers, raft.Server{
				ID:      deriveServerID(p),
				Address: raft.ServerAddress(p),
			})
		}
		fut := r.BootstrapCluster(raft.Configuration{Servers: servers})
		if err := fut.Error(); err != nil && !errors.Is(err, raft.ErrCantBootstrap) {
			// ErrCantBootstrap means cluster is already bootstrapped; that's fine.
			return nil, fmt.Errorf("bootstrap: %w", err)
		}
	}
	return n, nil
}

// deriveServerID returns a deterministic server id from a raft address.
func deriveServerID(addr string) raft.ServerID {
	// "node1:9020" -> "node1"
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return raft.ServerID(addr)
	}
	return raft.ServerID(host)
}

// Apply submits a command and returns the FSM result.
func (n *Node) Apply(ctx context.Context, cmd Command) (ApplyResult, error) {
	if n.r.State() != raft.Leader {
		return ApplyResult{}, ErrNotLeader
	}
	buf, err := json.Marshal(cmd)
	if err != nil {
		return ApplyResult{}, err
	}
	fut := n.r.Apply(buf, 30*time.Second)
	if err := fut.Error(); err != nil {
		return ApplyResult{}, err
	}
	resp := fut.Response()
	if ar, ok := resp.(ApplyResult); ok {
		if ar.Error != "" {
			return ar, errors.New(ar.Error)
		}
		return ar, nil
	}
	return ApplyResult{}, nil
}

// IsLeader reports whether this node is the Raft leader.
func (n *Node) IsLeader() bool {
	return n.r.State() == raft.Leader
}

// LeaderAddress returns the raft address of the current leader.
func (n *Node) LeaderAddress() string {
	return string(n.r.Leader())
}

// State returns the current raft state.
func (n *Node) State() raft.RaftState {
	return n.r.State()
}

// Stats returns raft statistics.
func (n *Node) Stats() map[string]string {
	return n.r.Stats()
}

// Shutdown stops the node.
func (n *Node) Shutdown() error {
	return n.r.Shutdown().Error()
}

// SetExecutor injects the DML/Mutation executor used by the FSM.
func (n *Node) SetExecutor(e Executor) {
	n.fsm.mu.Lock()
	n.fsm.executor = e
	n.fsm.mu.Unlock()
}

// ErrNotLeader is returned when a write is attempted on a non-leader node.
var ErrNotLeader = errors.New("not raft leader")

// EncodeCommand builds a Command from a typed payload.
func EncodeCommand(t CommandType, payload any) (Command, error) {
	buf, err := json.Marshal(payload)
	if err != nil {
		return Command{}, err
	}
	return Command{Type: t, Payload: buf}, nil
}

// MustEncode panics on encoding error (for tests).
func MustEncode(t CommandType, payload any) Command {
	c, err := EncodeCommand(t, payload)
	if err != nil {
		panic(err)
	}
	return c
}

// DecodePayload is a small helper to unmarshal command payloads.
func DecodePayload(cmd Command, dst any) error {
	return json.Unmarshal(cmd.Payload, dst)
}

// Executor handles DML/Mutation commands inside the FSM. The leader executes
// them directly; followers replay them deterministically.
type Executor interface {
	Apply(cmd Command) ApplyResult
}
