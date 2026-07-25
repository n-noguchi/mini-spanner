package api

import (
	"context"
	"fmt"
	"time"
	"cloud.google.com/go/spanner/apiv1/spannerpb"
	rpcstatus "google.golang.org/genproto/googleapis/rpc/status"
	structpb "google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"mini-spanner/internal/engine"
	"mini-spanner/internal/raftnode"
	"mini-spanner/internal/session"
)

// ---------------- Sessions ----------------

func (s *Server) CreateSession(ctx context.Context, req *spannerpb.CreateSessionRequest) (*spannerpb.Session, error) {
	inst, db, err := databaseFromName(req.Database)
	if err != nil {
		return nil, toGRPCError(err)
	}
	_ = inst
	sess, err := s.sessMgr.CreateSession(db)
	if err != nil {
		return nil, toGRPCError(err)
	}
	return sess.ToProto(), nil
}

func (s *Server) BatchCreateSessions(ctx context.Context, req *spannerpb.BatchCreateSessionsRequest) (*spannerpb.BatchCreateSessionsResponse, error) {
	inst, db, err := databaseFromName(req.Database)
	if err != nil {
		return nil, toGRPCError(err)
	}
	_ = inst
	var sessions []*spannerpb.Session
	count := int(req.SessionCount)
	if count <= 0 {
		count = 1
	}
	for i := 0; i < count; i++ {
		sess, err := s.sessMgr.CreateSession(db)
		if err != nil {
			return nil, toGRPCError(err)
		}
		sessions = append(sessions, sess.ToProto())
	}
	return &spannerpb.BatchCreateSessionsResponse{Session: sessions}, nil
}

func (s *Server) GetSession(ctx context.Context, req *spannerpb.GetSessionRequest) (*spannerpb.Session, error) {
	sess, err := s.sessMgr.GetSession(req.Name)
	if err != nil {
		return nil, toGRPCError(err)
	}
	return sess.ToProto(), nil
}

func (s *Server) ListSessions(ctx context.Context, req *spannerpb.ListSessionsRequest) (*spannerpb.ListSessionsResponse, error) {
	all, err := s.sessMgr.ListSessions(req.Database)
	if err != nil {
		return nil, toGRPCError(err)
	}
	var sessions []*spannerpb.Session
	for _, sess := range all {
		sessions = append(sessions, sess.ToProto())
	}
	return &spannerpb.ListSessionsResponse{Sessions: sessions}, nil
}

func (s *Server) DeleteSession(ctx context.Context, req *spannerpb.DeleteSessionRequest) (*emptypbEmpty, error) {
	if err := s.sessMgr.DeleteSession(req.Name); err != nil {
		return nil, toGRPCError(err)
	}
	return &emptypbEmpty{}, nil
}

// ---------------- SQL ----------------

func (s *Server) ExecuteSql(ctx context.Context, req *spannerpb.ExecuteSqlRequest) (*spannerpb.ResultSet, error) {
	if isDml(req.Sql) && s.raft != nil {
		sel := req.GetTransaction()
		if isTransactionalSel(sel) {
			// Buffer the DML until commit so the transaction is atomic.
			return s.bufferDml(ctx, req)
		}
		return s.executeDmlViaRaft(ctx, req.Session, req.Sql, req.GetParamTypes(), req.GetParams().GetFields())
	}
	rs, tx, isSingleUse, err := s.executeSqlInternal(ctx, req.Session, req.GetTransaction(), req.Sql, req.GetParamTypes(), req.GetParams().GetFields(), false)
	if err != nil {
		return nil, toGRPCError(err)
	}
	if isSingleUse && tx != nil {
		// single-use read/write implicit tx: commit on success of DML.
		if isDml(req.Sql) {
			if _, err := tx.Commit(ctx); err != nil {
				return nil, toGRPCError(err)
			}
		} else {
			_ = tx.Rollback()
		}
	}
	return rs, nil
}

func (s *Server) ExecuteStreamingSql(req *spannerpb.ExecuteSqlRequest, stream spannerpb.Spanner_ExecuteStreamingSqlServer) error {
	ctx := stream.Context()
	if isDml(req.Sql) && s.raft != nil {
		sel := req.GetTransaction()
		if isTransactionalSel(sel) {
			rs, err := s.bufferDml(ctx, req)
			if err != nil {
				return toGRPCError(err)
			}
			return toGRPCError(stream.Send(toPartial(rs, true)))
		}
		rs, err := s.executeDmlViaRaft(ctx, req.Session, req.Sql, req.GetParamTypes(), req.GetParams().GetFields())
		if err != nil {
			return toGRPCError(err)
		}
		return toGRPCError(stream.Send(toPartial(rs, true)))
	}
	rs, tx, isSingleUse, err := s.executeSqlInternal(ctx, req.Session, req.GetTransaction(), req.Sql, req.GetParamTypes(), req.GetParams().GetFields(), true)
	if err != nil {
		return toGRPCError(err)
	}
	if err := stream.Send(toPartial(rs, true)); err != nil {
		return toGRPCError(err)
	}
	if isSingleUse && tx != nil {
		if isDml(req.Sql) {
			if _, err := tx.Commit(ctx); err != nil {
				return toGRPCError(err)
			}
		} else {
			_ = tx.Rollback()
		}
	}
	return nil
}

func (s *Server) ExecuteBatchDml(ctx context.Context, req *spannerpb.ExecuteBatchDmlRequest) (*spannerpb.ExecuteBatchDmlResponse, error) {
	sess, err := s.sessMgr.GetSession(req.Session)
	if err != nil {
		return nil, toGRPCError(err)
	}
	if s.raft != nil {
		tx, _, err := sess.ActiveOrBegin(ctx, req.GetTransaction(), false)
		if err != nil {
			return nil, toGRPCError(err)
		}
		for _, st := range req.Statements {
			params := session.EncodeParams(st.GetParams().GetFields(), st.GetParamTypes())
			rewritten, args, err := engine.EncodeForReplication(st.Sql, params)
			if err != nil {
				return nil, toGRPCError(err)
			}
			tx.BufferDML(rewritten, toBufferedArgs(args))
		}
		resp := &spannerpb.ExecuteBatchDmlResponse{
			ResultSets: make([]*spannerpb.ResultSet, len(req.Statements)),
			Status:     &rpcstatus.Status{Code: 0},
		}
		for i := range req.Statements {
			md := &spannerpb.ResultSetMetadata{}
			// First result set carries the begun transaction id.
			if i == 0 {
				if _, ok := req.GetTransaction().GetSelector().(*spannerpb.TransactionSelector_Begin); ok {
					md.Transaction = &spannerpb.Transaction{Id: tx.ID}
				}
			}
			resp.ResultSets[i] = &spannerpb.ResultSet{
				Metadata: md,
				Stats:    &spannerpb.ResultSetStats{RowCount: &spannerpb.ResultSetStats_RowCountExact{RowCountExact: 0}},
			}
		}
		return resp, nil
	}
	tx, _, err := sess.ActiveOrBegin(ctx, req.GetTransaction(), false)
	if err != nil {
		return nil, toGRPCError(err)
	}
	var respResultSets []*spannerpb.ResultSet
	for _, st := range req.Statements {
		params := session.EncodeParams(st.GetParams().GetFields(), st.GetParamTypes())
		res, err := engine.ExecuteSQL(ctx, sess.Database, tx.SQLTx, st.Sql, params)
		if err != nil {
			return &spannerpb.ExecuteBatchDmlResponse{
				ResultSets: respResultSets,
				Status:     &rpcstatus.Status{Code: 2, Message: err.Error()},
			}, nil
		}
		respResultSets = append(respResultSets, toResultSet(res, tx, false))
	}
	return &spannerpb.ExecuteBatchDmlResponse{ResultSets: respResultSets, Status: &rpcstatus.Status{Code: 0}}, nil
}

// executeSqlInternal resolves the transaction, runs the query, and returns the
// ResultSet plus transaction bookkeeping.
func (s *Server) executeSqlInternal(ctx context.Context, sessionName string, sel *spannerpb.TransactionSelector, query string, types map[string]*spannerpb.Type, vals map[string]*structpb.Value, _ bool) (*spannerpb.ResultSet, *session.Transaction, bool, error) {
	sess, err := s.sessMgr.GetSession(sessionName)
	if err != nil {
		return nil, nil, false, err
	}
	readOnly := !isDml(query)
	tx, isFresh, err := sess.ActiveOrBegin(ctx, sel, readOnly)
	if err != nil {
		return nil, nil, false, err
	}
	params := session.EncodeParams(vals, types)
	res, err := engine.ExecuteSQL(ctx, sess.Database, tx.SQLTx, query, params)
	if err != nil {
		if isFresh {
			_ = tx.Rollback()
		}
		return nil, nil, false, err
	}
	// singleUse => we report tx id but caller commits/rolls back.
	rs := toResultSet(res, tx, isFresh && sel != nil && isSingleUseSel(sel))
	return rs, tx, isFresh && (sel == nil || isSingleUseSel(sel)), nil
}

func isSingleUseSel(sel *spannerpb.TransactionSelector) bool {
	if sel == nil {
		return false
	}
	_, ok := sel.Selector.(*spannerpb.TransactionSelector_SingleUse)
	return ok
}

func isDml(q string) bool {
	for _, p := range []string{"INSERT", "UPDATE", "DELETE", "MERGE"} {
		if startsWithWord(q, p) {
			return true
		}
	}
	return false
}

func startsWithWord(s, prefix string) bool {
	i := 0
	for i < len(s) && (s[i] == ' ' || s[i] == '\t' || s[i] == '\n') {
		i++
	}
	if i+len(prefix) > len(s) {
		return false
	}
	if !equalFold(s[i:i+len(prefix)], prefix) {
		return false
	}
	if i+len(prefix) == len(s) {
		return true
	}
	c := s[i+len(prefix)]
	return c == ' ' || c == '\t' || c == '\n' || c == '('
}

func equalFold(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		ca, cb := a[i], b[i]
		if 'A' <= ca && ca <= 'Z' {
			ca += 32
		}
		if 'A' <= cb && cb <= 'Z' {
			cb += 32
		}
		if ca != cb {
			return false
		}
	}
	return true
}

// toResultSet converts an engine.Result into a Spanner ResultSet.
func toResultSet(res *engine.Result, tx *session.Transaction, includeTx bool) *spannerpb.ResultSet {
	fields := make([]*spannerpb.StructType_Field, 0, len(res.Fields))
	for _, f := range res.Fields {
		fields = append(fields, &spannerpb.StructType_Field{
			Name: f.Name,
			Type: f.Type,
		})
	}
	meta := &spannerpb.ResultSetMetadata{
		RowType: &spannerpb.StructType{Fields: fields},
	}
	if includeTx && tx != nil {
		meta.Transaction = &spannerpb.Transaction{
			Id:            tx.ID,
			ReadTimestamp: nil,
		}
	}
	rs := &spannerpb.ResultSet{
		Metadata: meta,
	}
	for _, row := range res.Rows {
		rs.Rows = append(rs.Rows, &structpb.ListValue{Values: row})
	}
	if res.Affected > 0 {
		rs.Stats = &spannerpb.ResultSetStats{
		RowCount: &spannerpb.ResultSetStats_RowCountExact{RowCountExact: res.Affected},
		}
	}
	return rs
}

func toPartial(rs *spannerpb.ResultSet, chunked bool) *spannerpb.PartialResultSet {
	var vals []*structpb.Value
	for _, row := range rs.GetRows() {
		vals = append(vals, row.Values...)
	}
	pr := &spannerpb.PartialResultSet{
		Metadata: rs.GetMetadata(),
		Stats:    rs.GetStats(),
		Values:   vals,
	}
	return pr
}

// ---------------- Read ----------------

func (s *Server) Read(ctx context.Context, req *spannerpb.ReadRequest) (*spannerpb.ResultSet, error) {
	rs, _, err := s.readInternal(ctx, req.Session, req.GetTransaction(), req.Table, req.Index, req.Columns, req.KeySet, req.Limit)
	if err != nil {
		return nil, toGRPCError(err)
	}
	return rs, nil
}

func (s *Server) StreamingRead(req *spannerpb.ReadRequest, stream spannerpb.Spanner_StreamingReadServer) error {
	ctx := stream.Context()
	rs, _, err := s.readInternal(ctx, req.Session, req.GetTransaction(), req.Table, req.Index, req.Columns, req.KeySet, req.Limit)
	if err != nil {
		return toGRPCError(err)
	}
	if err := stream.Send(toPartial(rs, true)); err != nil {
		return toGRPCError(err)
	}
	return nil
}

func (s *Server) readInternal(ctx context.Context, sessionName string, sel *spannerpb.TransactionSelector, table, index string, cols []string, ks *spannerpb.KeySet, limit int64) (*spannerpb.ResultSet, *session.Transaction, error) {
	sess, err := s.sessMgr.GetSession(sessionName)
	if err != nil {
		return nil, nil, err
	}
	tx, isFresh, err := sess.ActiveOrBegin(ctx, sel, true)
	if err != nil {
		return nil, nil, err
	}
	rr := &engine.ReadRequest{Table: table, Index: index, Columns: cols, KeySet: ks, Limit: limit}
	res, err := engine.Read(ctx, sess.Database, tx.SQLTx, rr)
	if err != nil {
		if isFresh {
			_ = tx.Rollback()
		}
		return nil, nil, err
	}
	rs := toResultSet(res, tx, isFresh && isSingleUseSel(sel))
	if isFresh && isSingleUseSel(sel) {
		_ = tx.Rollback()
	}
	return rs, tx, nil
}

// ---------------- Transactions ----------------

func (s *Server) BeginTransaction(ctx context.Context, req *spannerpb.BeginTransactionRequest) (*spannerpb.Transaction, error) {
	sess, err := s.sessMgr.GetSession(req.Session)
	if err != nil {
		return nil, toGRPCError(err)
	}
	tx, err := sess.BeginTransaction(ctx, req.GetOptions())
	if err != nil {
		return nil, toGRPCError(err)
	}
	resp := &spannerpb.Transaction{Id: tx.ID}
	return resp, nil
}

func (s *Server) Commit(ctx context.Context, req *spannerpb.CommitRequest) (*spannerpb.CommitResponse, error) {
	sess, err := s.sessMgr.GetSession(req.Session)
	if err != nil {
		return nil, toGRPCError(err)
	}
	if s.raft != nil {
		// Flush buffered DML + mutations as a single atomic raft command.
		var specs []raftnode.StatementSpec
		var changeRecs []raftnode.ChangeRecordSpec
		commitTS := timestamppb.Now().AsTime().UTC().Format("2006-01-02T15:04:05.999999999Z")
		txnID := fmt.Sprintf("txn-%d", time.Now().UnixNano())
		if tx := sess.ActiveTx(); tx != nil {
			for _, bs := range tx.FlushDML() {
				specs = append(specs, raftnode.StatementSpec{SQL: bs.SQL, Args: toNamedFromBuffered(bs.Args)})
			}
		}
		if len(req.Mutations) > 0 {
			mutStmts, err := engine.MutationToStatements(sess.Database, req.Mutations)
			if err != nil {
				return nil, toGRPCError(err)
			}
			specs = append(specs, toSpecs(mutStmts)...)
			crs, err := engine.MutationToChangeRecords(sess.Database, req.Mutations)
			if err != nil {
				return nil, toGRPCError(err)
			}
			changeRecs = toChangeRecordSpecs(crs)
		}
		if len(specs) > 0 || len(changeRecs) > 0 {
			payload := raftnode.ExecuteStatementsPayload{
				Database:        sess.Database.FullName(),
				Statements:      specs,
				ChangeRecords:   changeRecs,
				CommitTimestamp: commitTS,
				TransactionID:   txnID,
			}
			cmd, err := raftnode.EncodeCommand(raftnode.CmdApplyMutations, payload)
			if err != nil {
				return nil, toGRPCError(err)
			}
			if _, err := s.applyRaft(ctx, cmd); err != nil {
				return nil, toGRPCError(err)
			}
		}
		// Discard any local SQLite tx that was opened for this session.
		if tx := sess.ActiveTx(); tx != nil {
			_ = tx.Rollback()
		}
		return &spannerpb.CommitResponse{CommitTimestamp: timestamppb.Now()}, nil
	}
	// Resolve transaction: either explicit id or implicit single-use.
	tx, isFresh, err := resolveCommitTx(ctx, sess, req)
	if err != nil {
		return nil, toGRPCError(err)
	}
	if len(req.Mutations) > 0 {
		tx.BufferWrite(req.Mutations)
	}
	ts, err := tx.Commit(ctx)
	if err != nil {
		return nil, toGRPCError(err)
	}
	_ = isFresh
	return &spannerpb.CommitResponse{CommitTimestamp: timestamppb.New(ts)}, nil
}

func resolveCommitTx(ctx context.Context, sess *session.Session, req *spannerpb.CommitRequest) (*session.Transaction, bool, error) {
	if tx := req.GetTransactionId(); tx != nil {
		return sess.ActiveOrBeginID(ctx, tx)
	}
	// Single-use transaction with mutations.
	tx, err := sess.BeginTransaction(ctx, &spannerpb.TransactionOptions{Mode: &spannerpb.TransactionOptions_ReadWrite_{ReadWrite: &spannerpb.TransactionOptions_ReadWrite{}}})
	if err != nil {
		return nil, false, err
	}
	return tx, true, nil
}

func (s *Server) Rollback(ctx context.Context, req *spannerpb.RollbackRequest) (*emptypbEmpty, error) {
	sess, err := s.sessMgr.GetSession(req.Session)
	if err != nil {
		return nil, toGRPCError(err)
	}
	if err := sess.RollbackID(req.GetTransactionId()); err != nil {
		return nil, toGRPCError(err)
	}
	return &emptypbEmpty{}, nil
}

// PartitionQuery/PartitionRead are best-effort: return a single partition.
func (s *Server) PartitionQuery(ctx context.Context, req *spannerpb.PartitionQueryRequest) (*spannerpb.PartitionResponse, error) {
	return s.singlePartition(req.GetSession(), req.GetTransaction())
}
func (s *Server) PartitionRead(ctx context.Context, req *spannerpb.PartitionReadRequest) (*spannerpb.PartitionResponse, error) {
	return s.singlePartition(req.GetSession(), req.GetTransaction())
}

func (s *Server) singlePartition(sessionName string, sel *spannerpb.TransactionSelector) (*spannerpb.PartitionResponse, error) {
	sess, err := s.sessMgr.GetSession(sessionName)
	if err != nil {
		return nil, toGRPCError(err)
	}
	tx, _, err := sess.ActiveOrBegin(context.Background(), sel, true)
	if err != nil {
		return nil, toGRPCError(err)
	}
	return &spannerpb.PartitionResponse{
		Partitions: []*spannerpb.Partition{{PartitionToken: []byte("p0")}},
		Transaction: &spannerpb.Transaction{Id: tx.ID},
	}, nil
}

// BatchWrite applies each mutation group as its own atomic transaction and
// streams a response per group.
func (s *Server) BatchWrite(req *spannerpb.BatchWriteRequest, stream spannerpb.Spanner_BatchWriteServer) error {
	ctx := stream.Context()
	sess, err := s.sessMgr.GetSession(req.GetSession())
	if err != nil {
		return toGRPCError(err)
	}
	for i, mg := range req.GetMutationGroups() {
		idx := int32(i)
		stmts, err := engine.MutationToStatements(sess.Database, mg.GetMutations())
		if err != nil {
			if sendErr := stream.Send(&spannerpb.BatchWriteResponse{
				Indexes: []int32{idx},
				Status:  &rpcstatus.Status{Code: 2, Message: err.Error()},
			}); sendErr != nil {
				return sendErr
			}
			continue
		}
		crs, _ := engine.MutationToChangeRecords(sess.Database, mg.GetMutations())
		commitTS := timestamppb.Now().AsTime().UTC().Format("2006-01-02T15:04:05.999999999Z")
		payload := raftnode.ExecuteStatementsPayload{
			Database:        sess.Database.FullName(),
			Statements:      toSpecs(stmts),
			ChangeRecords:   toChangeRecordSpecs(crs),
			CommitTimestamp: commitTS,
			TransactionID:   fmt.Sprintf("batch-%d-%d", i, time.Now().UnixNano()),
		}
		applyErr := error(nil)
		if s.raft != nil {
			cmd, encErr := raftnode.EncodeCommand(raftnode.CmdApplyMutations, payload)
			if encErr != nil {
				if sendErr := stream.Send(&spannerpb.BatchWriteResponse{
					Indexes: []int32{idx}, Status: &rpcstatus.Status{Code: 2, Message: encErr.Error()},
				}); sendErr != nil {
					return sendErr
				}
				continue
			}
			_, applyErr = s.applyRaft(ctx, cmd)
		} else if len(stmts) > 0 {
			tx, txErr := sess.Database.BeginTx()
			if txErr != nil {
				if sendErr := stream.Send(&spannerpb.BatchWriteResponse{
					Indexes: []int32{idx}, Status: &rpcstatus.Status{Code: 2, Message: txErr.Error()},
				}); sendErr != nil {
					return sendErr
				}
				continue
			}
			_, mErr := engine.ApplyMutations(ctx, sess.Database, tx, mg.GetMutations())
			if mErr != nil {
				_ = tx.Rollback()
				applyErr = mErr
			} else {
				applyErr = tx.Commit()
			}
		}
		if applyErr != nil {
			if sendErr := stream.Send(&spannerpb.BatchWriteResponse{
				Indexes: []int32{idx}, Status: &rpcstatus.Status{Code: 2, Message: applyErr.Error()},
			}); sendErr != nil {
				return sendErr
			}
			continue
		}
		if err := stream.Send(&spannerpb.BatchWriteResponse{
			Indexes:         []int32{idx},
			Status:          &rpcstatus.Status{Code: 0},
			CommitTimestamp: timestamppb.Now(),
		}); err != nil {
			return err
		}
	}
	return nil
}

// ---------------- Raft-replicated write helpers ----------------

// executeDmlViaRaft converts a DML statement into a replicated command and
// applies it through Raft. Returns a ResultSet carrying only row-count stats.
func (s *Server) executeDmlViaRaft(ctx context.Context, sessionName, sql string, types map[string]*spannerpb.Type, vals map[string]*structpb.Value) (*spannerpb.ResultSet, error) {
	sess, err := s.sessMgr.GetSession(sessionName)
	if err != nil {
		return nil, toGRPCError(err)
	}
	params := session.EncodeParams(vals, types)
	rewritten, args, err := engine.EncodeForReplication(sql, params)
	if err != nil {
		return nil, toGRPCError(err)
	}
	payload := raftnode.ExecuteStatementsPayload{
		Database:   sess.Database.FullName(),
		Statements: []raftnode.StatementSpec{{SQL: rewritten, Args: toNamedArgs(args)}},
	}
	cmd, err := raftnode.EncodeCommand(raftnode.CmdExecuteDML, payload)
	if err != nil {
		return nil, toGRPCError(err)
	}
	res, err := s.applyRaft(ctx, cmd)
	if err != nil {
		return nil, toGRPCError(err)
	}
	return &spannerpb.ResultSet{
		Metadata: &spannerpb.ResultSetMetadata{},
		Stats: &spannerpb.ResultSetStats{
			RowCount: &spannerpb.ResultSetStats_RowCountExact{RowCountExact: res.RowsAffected},
		},
	}, nil
}

// batchDmlViaRaft replicates a batch of DML statements atomically.
func (s *Server) batchDmlViaRaft(ctx context.Context, sess *session.Session, req *spannerpb.ExecuteBatchDmlRequest) (*spannerpb.ExecuteBatchDmlResponse, error) {
	specs := make([]raftnode.StatementSpec, 0, len(req.Statements))
	for _, st := range req.Statements {
		params := session.EncodeParams(st.GetParams().GetFields(), st.GetParamTypes())
		rewritten, args, err := engine.EncodeForReplication(st.Sql, params)
		if err != nil {
			return nil, toGRPCError(err)
		}
		specs = append(specs, raftnode.StatementSpec{SQL: rewritten, Args: toNamedArgs(args)})
	}
	payload := raftnode.ExecuteStatementsPayload{
		Database:   sess.Database.FullName(),
		Statements: specs,
	}
	cmd, err := raftnode.EncodeCommand(raftnode.CmdExecuteDML, payload)
	if err != nil {
		return nil, toGRPCError(err)
	}
	if _, err := s.applyRaft(ctx, cmd); err != nil {
		return &spannerpb.ExecuteBatchDmlResponse{
			Status: &rpcstatus.Status{Code: 2, Message: err.Error()},
		}, toGRPCError(err)
	}
	// Best-effort per-statement result sets (row counts are aggregated).
	resp := &spannerpb.ExecuteBatchDmlResponse{
		ResultSets: make([]*spannerpb.ResultSet, len(specs)),
		Status:     &rpcstatus.Status{Code: 0},
	}
	for i := range specs {
		resp.ResultSets[i] = &spannerpb.ResultSet{
			Metadata: &spannerpb.ResultSetMetadata{},
			Stats: &spannerpb.ResultSetStats{
				RowCount: &spannerpb.ResultSetStats_RowCountExact{RowCountExact: 1},
			},
		}
	}
	return resp, nil
}

// commitMutationsViaRaft converts mutations to SQL statements and replicates.
func (s *Server) commitMutationsViaRaft(ctx context.Context, sess *session.Session, mutations []*spannerpb.Mutation) (*spannerpb.CommitResponse, error) {
	stmts, err := engine.MutationToStatements(sess.Database, mutations)
	if err != nil {
		return nil, toGRPCError(err)
	}
	crs, err := engine.MutationToChangeRecords(sess.Database, mutations)
	if err != nil {
		return nil, toGRPCError(err)
	}
	commitTS := timestamppb.Now().AsTime().UTC().Format("2006-01-02T15:04:05.999999999Z")
	payload := raftnode.ExecuteStatementsPayload{
		Database:        sess.Database.FullName(),
		Statements:      toSpecs(stmts),
		ChangeRecords:   toChangeRecordSpecs(crs),
		CommitTimestamp: commitTS,
		TransactionID:   fmt.Sprintf("txn-%d", time.Now().UnixNano()),
	}
	cmd, err := raftnode.EncodeCommand(raftnode.CmdApplyMutations, payload)
	if err != nil {
		return nil, toGRPCError(err)
	}
	if _, err := s.applyRaft(ctx, cmd); err != nil {
		return nil, toGRPCError(err)
	}
	return &spannerpb.CommitResponse{CommitTimestamp: timestamppb.Now()}, nil
}

func toChangeRecordSpecs(crs []engine.ChangeRecordInfo) []raftnode.ChangeRecordSpec {
	out := make([]raftnode.ChangeRecordSpec, len(crs))
	for i, c := range crs {
		out[i] = raftnode.ChangeRecordSpec{
			Table:      c.Table,
			ModType:    c.ModType,
			PrimaryKey: c.PrimaryKey,
			OldValues:  c.OldValues,
			NewValues:  c.NewValues,
		}
	}
	return out
}

func toNamedArgs(args []engine.ReplicatedArg) []raftnode.NamedArg {
	out := make([]raftnode.NamedArg, len(args))
	for i, a := range args {
		out[i] = raftnode.NamedArg{Name: a.Name, Value: a.JSONValue, IsBytes: a.IsBytes}
	}
	return out
}

func toBufferedArgs(args []engine.ReplicatedArg) []session.BufferedArg {
	out := make([]session.BufferedArg, len(args))
	for i, a := range args {
		out[i] = session.BufferedArg{Name: a.Name, Value: a.JSONValue, IsBytes: a.IsBytes}
	}
	return out
}

func toNamedFromBuffered(args []session.BufferedArg) []raftnode.NamedArg {
	out := make([]raftnode.NamedArg, len(args))
	for i, a := range args {
		out[i] = raftnode.NamedArg{Name: a.Name, Value: a.Value, IsBytes: a.IsBytes}
	}
	return out
}

// isTransactionalSel reports whether the selector targets a multi-statement
// transaction (begin or explicit id) as opposed to single-use.
func isTransactionalSel(sel *spannerpb.TransactionSelector) bool {
	if sel == nil {
		return false
	}
	switch sel.Selector.(type) {
	case *spannerpb.TransactionSelector_Begin, *spannerpb.TransactionSelector_Id:
		return true
	}
	return false
}

// bufferDml rewrites and buffers a DML statement in the active transaction.
func (s *Server) bufferDml(ctx context.Context, req *spannerpb.ExecuteSqlRequest) (*spannerpb.ResultSet, error) {
	sess, err := s.sessMgr.GetSession(req.Session)
	if err != nil {
		return nil, toGRPCError(err)
	}
	tx, _, err := sess.ActiveOrBegin(ctx, req.GetTransaction(), false)
	if err != nil {
		return nil, toGRPCError(err)
	}
	params := session.EncodeParams(req.GetParams().GetFields(), req.GetParamTypes())
	rewritten, args, err := engine.EncodeForReplication(req.Sql, params)
	if err != nil {
		return nil, toGRPCError(err)
	}
	tx.BufferDML(rewritten, toBufferedArgs(args))
	md := &spannerpb.ResultSetMetadata{}
	// When the client asked us to begin a transaction, echo the transaction id
	// back so subsequent statements in the same transaction can reference it.
	if _, ok := req.GetTransaction().GetSelector().(*spannerpb.TransactionSelector_Begin); ok {
		md.Transaction = &spannerpb.Transaction{Id: tx.ID}
	}
	return &spannerpb.ResultSet{
		Metadata: md,
		Stats:    &spannerpb.ResultSetStats{RowCount: &spannerpb.ResultSetStats_RowCountExact{RowCountExact: 1}},
	}, nil
}

func toSpecs(stmts []engine.ReplicatedStatement) []raftnode.StatementSpec {
	out := make([]raftnode.StatementSpec, len(stmts))
	for i, st := range stmts {
		out[i] = raftnode.StatementSpec{SQL: st.SQL, Args: toNamedArgs(st.Args)}
	}
	return out
}

// Avoid unused import warning for time when not needed elsewhere.
var _ = time.Now
