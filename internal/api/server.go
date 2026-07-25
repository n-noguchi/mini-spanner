// Package api implements the Spanner gRPC services backed by mini-spanner.
package api

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	"cloud.google.com/go/iam/apiv1/iampb"
	"cloud.google.com/go/longrunning/autogen/longrunningpb"
	"cloud.google.com/go/spanner/admin/database/apiv1/databasepb"
	"cloud.google.com/go/spanner/admin/instance/apiv1/instancepb"
	"cloud.google.com/go/spanner/apiv1/spannerpb"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/emptypb"

	"mini-spanner/internal/raftnode"
	"mini-spanner/internal/session"
	"mini-spanner/internal/store"
)

// Server hosts all Spanner admin + data services.
type Server struct {
	store   *store.Store
	sessMgr *session.Manager
	ops     *opStore
	raft    *raftnode.Node // optional: nil when running standalone

	// Embedded unimplemented servers for forward compatibility.
	spannerpb.UnimplementedSpannerServer
	databasepb.UnimplementedDatabaseAdminServer
	instancepb.UnimplementedInstanceAdminServer
	longrunningpb.UnimplementedOperationsServer
}

// New constructs a Server backed by the given store (standalone mode).
func New(s *store.Store) *Server {
	return &Server{
		store:   s,
		sessMgr: session.NewManager(s),
		ops:     newOpStore(),
	}
}

// NewWithRaft constructs a Server that replicates all writes through raft.
func NewWithRaft(s *store.Store, n *raftnode.Node) *Server {
	srv := New(s)
	srv.raft = n
	n.SetExecutor(raftnode.NewLocalExecutor(s))
	return srv
}

// HasRaft reports whether this server is part of a raft cluster.
func (s *Server) HasRaft() bool { return s.raft != nil }

// IsLeader reports whether this node is the raft leader (true if standalone).
func (s *Server) IsLeader() bool {
	if s.raft == nil {
		return true
	}
	return s.raft.IsLeader()
}

// applyRaft submits a command through raft (when enabled), returning the FSM
// result. In standalone mode it returns a sentinel result and the caller is
// expected to perform the local store operation directly.
func (s *Server) applyRaft(ctx context.Context, cmd raftnode.Command) (raftnode.ApplyResult, error) {
	if s.raft == nil {
		return raftnode.ApplyResult{}, nil
	}
	if !s.raft.IsLeader() {
		return raftnode.ApplyResult{}, status.Error(codes.FailedPrecondition, "not raft leader; connect to the leader node")
	}
	return s.raft.Apply(ctx, cmd)
}

// Register attaches all services to the gRPC server.
func (s *Server) Register(g *grpc.Server) {
	spannerpb.RegisterSpannerServer(g, s)
	databasepb.RegisterDatabaseAdminServer(g, s)
	instancepb.RegisterInstanceAdminServer(g, s)
	longrunningpb.RegisterOperationsServer(g, s)
}

// ---------------- IAM (shared by Database/Instance admin) ----------------

func (s *Server) GetIamPolicy(ctx context.Context, req *iampb.GetIamPolicyRequest) (*iampb.Policy, error) {
	return &iampb.Policy{}, nil
}
func (s *Server) SetIamPolicy(ctx context.Context, req *iampb.SetIamPolicyRequest) (*iampb.Policy, error) {
	return &iampb.Policy{}, nil
}
func (s *Server) TestIamPermissions(ctx context.Context, req *iampb.TestIamPermissionsRequest) (*iampb.TestIamPermissionsResponse, error) {
	return &iampb.TestIamPermissionsResponse{}, nil
}

// ---------------- operation store ----------------

type opStore struct {
	mu  sync.Mutex
	ops map[string]*longrunningpb.Operation
}

func newOpStore() *opStore {
	return &opStore{ops: map[string]*longrunningpb.Operation{}}
}

func (o *opStore) put(op *longrunningpb.Operation) {
	o.mu.Lock()
	o.ops[op.Name] = op
	o.mu.Unlock()
}

func (o *opStore) get(name string) (*longrunningpb.Operation, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	op, ok := o.ops[name]
	return op, ok
}

func (o *opStore) list(prefix string) []*longrunningpb.Operation {
	o.mu.Lock()
	defer o.mu.Unlock()
	var out []*longrunningpb.Operation
	for name, op := range o.ops {
		if prefix == "" || strings.HasPrefix(name, prefix) {
			out = append(out, op)
		}
	}
	return out
}

func (o *opStore) delete(name string) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	if _, ok := o.ops[name]; !ok {
		return false
	}
	delete(o.ops, name)
	return true
}

// makeDoneOp constructs a completed long-running operation carrying the given
// response and (optional) metadata messages.
func (s *Server) makeDoneOp(parent string, resp, meta proto.Message) (*longrunningpb.Operation, error) {
	name := parent + "/operations/" + uuid.NewString()
	op := &longrunningpb.Operation{
		Name: name,
		Done: true,
	}
	if resp != nil {
		any, err := anypb.New(resp)
		if err != nil {
			return nil, err
		}
		op.Result = &longrunningpb.Operation_Response{Response: any}
	}
	if meta != nil {
		any, err := anypb.New(meta)
		if err != nil {
			return nil, err
		}
		op.Metadata = any
	}
	s.ops.put(op)
	return op, nil
}

// ---------------- Operations RPC ----------------

func (s *Server) GetOperation(ctx context.Context, req *longrunningpb.GetOperationRequest) (*longrunningpb.Operation, error) {
	op, ok := s.ops.get(req.Name)
	if !ok {
		return nil, status.Errorf(codes.NotFound, "operation %q not found", req.Name)
	}
	return op, nil
}

func (s *Server) ListOperations(ctx context.Context, req *longrunningpb.ListOperationsRequest) (*longrunningpb.ListOperationsResponse, error) {
	ops := s.ops.list(req.Name)
	return &longrunningpb.ListOperationsResponse{Operations: ops}, nil
}

func (s *Server) CancelOperation(ctx context.Context, req *longrunningpb.CancelOperationRequest) (*emptypb.Empty, error) {
	s.ops.delete(req.Name)
	return &emptypb.Empty{}, nil
}

func (s *Server) DeleteOperation(ctx context.Context, req *longrunningpb.DeleteOperationRequest) (*emptypb.Empty, error) {
	s.ops.delete(req.Name)
	return &emptypb.Empty{}, nil
}

// emptypbEmpty is retained as an alias for any legacy references.
type emptypbEmpty = emptypb.Empty

// ---------------- helpers ----------------

// toGRPCError maps internal errors into gRPC status errors.
func toGRPCError(err error) error {
	if err == nil {
		return nil
	}
	if st, ok := status.FromError(err); ok && st.Code() != codes.Unknown {
		return err
	}
	var se *statusErr
	if errors.As(err, &se) {
		return status.Error(se.code(), se.Error())
	}
	msg := err.Error()
	switch {
	case strings.Contains(msg, "not found"):
		return status.Error(codes.NotFound, msg)
	case strings.Contains(msg, "already exists"):
		return status.Error(codes.AlreadyExists, msg)
	case strings.Contains(msg, "syntax"):
		return status.Error(codes.InvalidArgument, msg)
	}
	return status.Error(codes.Internal, msg)
}

type statusErr struct {
	msg  string
	kind string
}

func (e *statusErr) Error() string { return e.msg }

func (e *statusErr) code() codes.Code {
	switch e.kind {
	case "NOT_FOUND":
		return codes.NotFound
	case "ALREADY_EXISTS":
		return codes.AlreadyExists
	case "ABORTED":
		return codes.Aborted
	case "FAILED_PRECONDITION":
		return codes.FailedPrecondition
	case "INVALID_ARGUMENT":
		return codes.InvalidArgument
	}
	return codes.Internal
}

func errNotFound(format string, a ...any) error {
	return &statusErr{msg: fmt.Sprintf(format, a...), kind: "NOT_FOUND"}
}
func errAlreadyExists(format string, a ...any) error {
	return &statusErr{msg: fmt.Sprintf(format, a...), kind: "ALREADY_EXISTS"}
}
func errInvalid(format string, a ...any) error {
	return &statusErr{msg: fmt.Sprintf(format, a...), kind: "INVALID_ARGUMENT"}
}
func errFailedPrecondition(format string, a ...any) error {
	return &statusErr{msg: fmt.Sprintf(format, a...), kind: "FAILED_PRECONDITION"}
}

// Resource name parsing helpers.

// instanceFromName extracts the instance resource name from various forms.
// Accepted: "projects/P/instances/I".
func instanceFromName(name string) (string, error) {
	parts := strings.Split(name, "/")
	if len(parts) != 4 || parts[0] != "projects" || parts[2] != "instances" {
		return "", errInvalid("invalid instance name %q", name)
	}
	return strings.Join(parts, "/"), nil
}

// databaseFromName extracts both instance and database resource names.
// Accepted: "projects/P/instances/I/databases/D".
func databaseFromName(name string) (instance, database string, err error) {
	parts := strings.Split(name, "/")
	if len(parts) != 6 || parts[0] != "projects" || parts[2] != "instances" || parts[4] != "databases" {
		return "", "", errInvalid("invalid database name %q", name)
	}
	return strings.Join(parts[:4], "/"), strings.Join(parts, "/"), nil
}

// sessionFromName extracts the database and session name.
func sessionFromName(name string) (database, session string, err error) {
	parts := strings.Split(name, "/")
	if len(parts) != 8 || parts[0] != "projects" || parts[2] != "instances" || parts[4] != "databases" || parts[6] != "sessions" {
		return "", "", errInvalid("invalid session name %q", name)
	}
	return strings.Join(parts[:6], "/"), strings.Join(parts, "/"), nil
}
