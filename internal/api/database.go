package api

import (
	"context"
	"fmt"
	"strings"
	"time"

	"cloud.google.com/go/longrunning/autogen/longrunningpb"
	"cloud.google.com/go/spanner/admin/database/apiv1/databasepb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"mini-spanner/internal/raftnode"
)

// ---------------- Databases ----------------

func (s *Server) ListDatabases(ctx context.Context, req *databasepb.ListDatabasesRequest) (*databasepb.ListDatabasesResponse, error) {
	inst, err := instanceFromName(req.Parent)
	if err != nil {
		return nil, toGRPCError(err)
	}
	dbs, err := s.store.ListDatabases(inst)
	if err != nil {
		return nil, toGRPCError(err)
	}
	var out []*databasepb.Database
	for _, d := range dbs {
		out = append(out, dbToProto(d))
	}
	return &databasepb.ListDatabasesResponse{Databases: out}, nil
}

func (s *Server) GetDatabase(ctx context.Context, req *databasepb.GetDatabaseRequest) (*databasepb.Database, error) {
	_, fullName, err := databaseFromName(req.Name)
	if err != nil {
		return nil, toGRPCError(err)
	}
	d, err := s.store.GetDatabase(fullName)
	if err != nil {
		return nil, toGRPCError(err)
	}
	if d == nil {
		return nil, statusNotFoundf("database %q not found", req.Name)
	}
	return dbToProto(d), nil
}

func (s *Server) CreateDatabase(ctx context.Context, req *databasepb.CreateDatabaseRequest) (*longrunningpb.Operation, error) {
	inst, err := instanceFromName(req.Parent)
	if err != nil {
		return nil, toGRPCError(err)
	}
	inst2, err := s.store.GetInstance(inst)
	if err != nil {
		return nil, toGRPCError(err)
	}
	if inst2 == nil {
		return nil, statusNotFoundf("instance %q not found", inst)
	}
	dbName := inst + "/databases/" + req.GetCreateStatement()
	// "CREATE DATABASE `<name>`" => extract the name.
	short := extractDbName(req.GetCreateStatement())
	if short != "" {
		dbName = inst + "/databases/" + short
	}
	dialect := databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL
	if req.GetDatabaseDialect() == databasepb.DatabaseDialect_POSTGRESQL {
		dialect = databasepb.DatabaseDialect_POSTGRESQL
	}
	createdAt := time.Now().UTC().Format(time.RFC3339)
	payload := raftnode.CreateDatabasePayload{
		FullName:  dbName,
		Instance:  inst,
		Dialect:   dialect.String(),
		CreatedAt: createdAt,
		ExtraDDL:  req.GetExtraStatements(),
	}
	cmd, err := raftnode.EncodeCommand(raftnode.CmdCreateDatabase, payload)
	if err != nil {
		return nil, toGRPCError(err)
	}
	if _, err := s.applyRaft(ctx, cmd); err != nil {
		return nil, toGRPCError(err)
	}
	if s.raft == nil {
		d, err := s.store.CreateDatabase(dbName, inst, dialect.String())
		if err != nil {
			return nil, toGRPCError(err)
		}
		if err := s.store.RecordDatabase(dbName, inst, dialect.String(), createdAt); err != nil {
			return nil, toGRPCError(err)
		}
		if len(req.GetExtraStatements()) > 0 {
			if err := d.ApplyDDL(req.GetExtraStatements()); err != nil {
				return nil, toGRPCError(err)
			}
		}
	}
	meta := &databasepb.CreateDatabaseMetadata{Database: dbName}
	resp := &databasepb.Database{Name: dbName, State: databasepb.Database_READY, DatabaseDialect: dialect}
	op, err := s.makeDoneOp(dbName, resp, meta)
	if err != nil {
		return nil, toGRPCError(err)
	}
	return op, nil
}

func (s *Server) UpdateDatabaseDdl(ctx context.Context, req *databasepb.UpdateDatabaseDdlRequest) (*longrunningpb.Operation, error) {
	_, fullName, err := databaseFromName(req.Database)
	if err != nil {
		return nil, toGRPCError(err)
	}
	d, err := s.store.GetDatabase(fullName)
	if err != nil {
		return nil, toGRPCError(err)
	}
	if d == nil {
		return nil, statusNotFoundf("database %q not found", req.Database)
	}
	payload := raftnode.ApplyDDLPayload{Database: fullName, Statements: req.GetStatements()}
	cmd, err := raftnode.EncodeCommand(raftnode.CmdApplyDDL, payload)
	if err != nil {
		return nil, toGRPCError(err)
	}
	if _, err := s.applyRaft(ctx, cmd); err != nil {
		return nil, toGRPCError(err)
	}
	if s.raft == nil {
		if err := d.ApplyDDL(req.GetStatements()); err != nil {
			return nil, toGRPCError(err)
		}
	}
	meta := &databasepb.UpdateDatabaseDdlMetadata{
		Database:        fullName,
		Statements:      req.GetStatements(),
		CommitTimestamps: []*timestamppb.Timestamp{timestamppb.Now()},
	}
	op, err := s.makeDoneOp(fullName, &emptypb.Empty{}, meta)
	if err != nil {
		return nil, toGRPCError(err)
	}
	return op, nil
}

func (s *Server) GetDatabaseDdl(ctx context.Context, req *databasepb.GetDatabaseDdlRequest) (*databasepb.GetDatabaseDdlResponse, error) {
	_, fullName, err := databaseFromName(req.Database)
	if err != nil {
		return nil, toGRPCError(err)
	}
	d, err := s.store.GetDatabase(fullName)
	if err != nil {
		return nil, toGRPCError(err)
	}
	if d == nil {
		return nil, statusNotFoundf("database %q not found", req.Database)
	}
	stmts, err := d.GetDDL()
	if err != nil {
		return nil, toGRPCError(err)
	}
	return &databasepb.GetDatabaseDdlResponse{Statements: stmts}, nil
}

func (s *Server) DropDatabase(ctx context.Context, req *databasepb.DropDatabaseRequest) (*emptypb.Empty, error) {
	cmd, err := raftnode.EncodeCommand(raftnode.CmdDropDatabase, struct {
		Name string `json:"name"`
	}{Name: req.Database})
	if err != nil {
		return nil, toGRPCError(err)
	}
	if _, err := s.applyRaft(ctx, cmd); err != nil {
		return nil, toGRPCError(err)
	}
	if s.raft == nil {
		if err := s.store.DropDatabase(req.Database); err != nil {
			return nil, toGRPCError(err)
		}
	}
	return &emptypb.Empty{}, nil
}

func (s *Server) ListDatabaseOperations(ctx context.Context, req *databasepb.ListDatabaseOperationsRequest) (*databasepb.ListDatabaseOperationsResponse, error) {
	return &databasepb.ListDatabaseOperationsResponse{}, nil
}

// ---------------- helpers ----------------

func dbToProto(d interface{ FullName() string; Instance() string; Dialect() string }) *databasepb.Database {
	dialect := databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL
	if strings.Contains(strings.ToUpper(d.Dialect()), "POSTGRES") {
		dialect = databasepb.DatabaseDialect_POSTGRESQL
	}
	return &databasepb.Database{
		Name:            d.FullName(),
		State:           databasepb.Database_READY,
		DatabaseDialect: dialect,
	}
}

func extractDbName(stmt string) string {
	upper := strings.ToUpper(strings.TrimSpace(stmt))
	const p = "CREATE DATABASE "
	if !strings.HasPrefix(upper, p) {
		return ""
	}
	rest := strings.TrimSpace(stmt[len(p):])
	if rest == "" {
		return ""
	}
	if rest[0] == '`' {
		end := strings.IndexByte(rest[1:], '`')
		if end >= 0 {
			return rest[1 : 1+end]
		}
	}
	// bare identifier
	for i, r := range rest {
		if r == ' ' || r == '\t' || r == '\n' {
			return rest[:i]
		}
	}
	return rest
}

// statusNotFoundf is a thin wrapper to avoid clashing with session pkg.
func statusNotFoundf(format string, a ...any) error {
	return errNotFound(format, a...)
}

func fmtDB(parent, name string) string { return fmt.Sprintf("%s/databases/%s", parent, name) }
