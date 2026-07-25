// Package session manages Spanner sessions and transactions.
package session

import (
	"context"
	"database/sql"
	"sync"
	"time"

	"cloud.google.com/go/spanner/apiv1/spannerpb"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	structpb "google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"mini-spanner/internal/engine"
	"mini-spanner/internal/store"
)

// Manager owns sessions keyed by full resource name.
type Manager struct {
	store *store.Store
	mu    sync.Mutex
	sess  map[string]*Session
}

// NewManager constructs a Manager.
func NewManager(s *store.Store) *Manager {
	return &Manager{store: s, sess: map[string]*Session{}}
}

// Session represents a Spanner session bound to a database.
type Session struct {
	Name      string
	CreatedAt time.Time
	Database  *store.Database

	mu       sync.Mutex
	activeTx *Transaction
}

// Transaction represents an in-flight Spanner transaction.
type Transaction struct {
	ID        []byte
	Session   *Session
	SQLTx     *sql.Tx
	ReadOnly  bool
	Mutations []*spannerpb.Mutation
	CreatedAt time.Time

	mu     sync.Mutex
	closed bool
	// bufferedDML holds DML statements (already rewritten to :name form with
	// JSON-encoded args) that should be applied atomically at commit time.
	bufferedDML []BufferedStatement
}

// BufferedStatement is a DML statement waiting to be replicated at commit.
type BufferedStatement struct {
	SQL  string
	Args []BufferedArg
}

// BufferedArg is one named argument of a buffered DML statement.
type BufferedArg struct {
	Name    string
	Value   []byte // raw JSON
	IsBytes bool
}

// BufferDML appends a rewritten DML statement to the transaction buffer.
func (t *Transaction) BufferDML(sql string, args []BufferedArg) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.bufferedDML = append(t.bufferedDML, BufferedStatement{SQL: sql, Args: args})
}

// FlushDML returns and clears the buffered DML statements.
func (t *Transaction) FlushDML() []BufferedStatement {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := t.bufferedDML
	t.bufferedDML = nil
	return out
}

// IsClosed reports whether the transaction has been committed or rolled back.
func (t *Transaction) IsClosed() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.closed
}

// CreateSession creates a new session bound to the given database.
func (m *Manager) CreateSession(dbFullName string) (*Session, error) {
	d, err := m.store.GetDatabase(dbFullName)
	if err != nil {
		return nil, err
	}
	if d == nil {
		return nil, statusNotFound("database %q not found", dbFullName)
	}
	id := uuid.NewString()
	name := dbFullName + "/sessions/" + id
	s := &Session{Name: name, CreatedAt: time.Now().UTC(), Database: d}
	m.mu.Lock()
	m.sess[name] = s
	m.mu.Unlock()
	return s, nil
}

// GetSession returns a session by name.
func (m *Manager) GetSession(name string) (*Session, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.sess[name]
	if !ok {
		return nil, statusNotFound("session %q not found", name)
	}
	return s, nil
}

// ListSessions returns sessions for a database.
func (m *Manager) ListSessions(dbFullName string) ([]*Session, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []*Session
	for name, s := range m.sess {
		if dbFullName == "" || hasPrefix(name, dbFullName+"/sessions/") {
			out = append(out, s)
		}
	}
	return out, nil
}

func hasPrefix(s, p string) bool {
	return len(s) >= len(p) && s[:len(p)] == p
}

// DeleteSession removes a session.
func (m *Manager) DeleteSession(name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.sess[name]
	if !ok {
		return statusNotFound("session %q not found", name)
	}
	if s.activeTx != nil && s.activeTx.SQLTx != nil {
		_ = s.activeTx.SQLTx.Rollback()
	}
	delete(m.sess, name)
	return nil
}

// BeginTransaction starts a new transaction on the session.
func (s *Session) BeginTransaction(ctx context.Context, opts *spannerpb.TransactionOptions) (*Transaction, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	// Close any previous tx.
	if s.activeTx != nil && s.activeTx.SQLTx != nil {
		_ = s.activeTx.SQLTx.Rollback()
	}
	sqlTx, err := s.Database.BeginTx()
	if err != nil {
		return nil, err
	}
	readOnly := false
	if opts != nil && opts.GetReadOnly() != nil {
		readOnly = true
	}
	t := &Transaction{
		ID:        []byte(uuid.NewString()),
		Session:   s,
		SQLTx:     sqlTx,
		ReadOnly:  readOnly,
		CreatedAt: time.Now().UTC(),
	}
	s.activeTx = t
	return t, nil
}

// ActiveOrBegin returns the active transaction, or begins a new single-use tx.
func (s *Session) ActiveOrBegin(ctx context.Context, selector *spannerpb.TransactionSelector, readOnly bool) (*Transaction, bool, error) {
	if selector != nil {
		switch selector.Selector.(type) {
		case *spannerpb.TransactionSelector_Begin:
			t, err := s.BeginTransaction(ctx, selector.GetBegin())
			if err != nil {
				return nil, false, err
			}
			return t, true, nil
		case *spannerpb.TransactionSelector_Id:
			t, err := s.findTxByID(selector.GetId())
			if err != nil {
				return nil, false, err
			}
			return t, false, nil
		case *spannerpb.TransactionSelector_SingleUse:
			t, err := s.BeginTransaction(ctx, selector.GetSingleUse())
			if err != nil {
				return nil, false, err
			}
			return t, true, nil
		}
	}
		// No selector => use active (if still open) or begin implicit single-use.
	s.mu.Lock()
	t := s.activeTx
	s.mu.Unlock()
	if t != nil && !t.IsClosed() {
		return t, false, nil
	}
	opts := &spannerpb.TransactionOptions{Mode: &spannerpb.TransactionOptions_ReadWrite_{ReadWrite: &spannerpb.TransactionOptions_ReadWrite{}}}
	if readOnly {
		opts = &spannerpb.TransactionOptions{Mode: &spannerpb.TransactionOptions_ReadOnly_{ReadOnly: &spannerpb.TransactionOptions_ReadOnly{}}}
	}
	nt, err := s.BeginTransaction(ctx, opts)
	if err != nil {
		return nil, false, err
	}
	return nt, true, nil
}

// ActiveTx returns the session's current transaction, or nil.
func (s *Session) ActiveTx() *Transaction {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.activeTx
}

func (s *Session) findTxByID(id []byte) (*Transaction, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.activeTx != nil && byteEqual(s.activeTx.ID, id) {
		return s.activeTx, nil
	}
	return nil, statusAborted("transaction id not found on session")
}

// ActiveOrBeginID resolves an explicit transaction id to its Transaction.
func (s *Session) ActiveOrBeginID(ctx context.Context, id []byte) (*Transaction, bool, error) {
	t, err := s.findTxByID(id)
	if err != nil {
		return nil, false, err
	}
	return t, false, nil
}

// RollbackID rolls back a transaction by id.
func (s *Session) RollbackID(id []byte) error {
	t, err := s.findTxByID(id)
	if err != nil {
		return err
	}
	return t.Rollback()
}

func byteEqual(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// BufferWrite stores mutations for later commit.
func (t *Transaction) BufferWrite(muts []*spannerpb.Mutation) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.Mutations = append(t.Mutations, muts...)
}

// Commit flushes mutations and commits the transaction.
func (t *Transaction) Commit(ctx context.Context) (time.Time, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return time.Time{}, statusFailedPrecondition("transaction already committed")
	}
	defer func() {
		t.closed = true
	}()
	if len(t.Mutations) > 0 {
		if _, err := engine.ApplyMutations(ctx, t.Session.Database, t.SQLTx, t.Mutations); err != nil {
			_ = t.SQLTx.Rollback()
			return time.Time{}, err
		}
	}
	if err := t.SQLTx.Commit(); err != nil {
		return time.Time{}, err
	}
	return time.Now().UTC(), nil
}

// Rollback aborts the transaction.
func (t *Transaction) Rollback() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return nil
	}
	t.closed = true
	return t.SQLTx.Rollback()
}

// ExecuteSQL runs SQL within the transaction (does not commit).
func ExecuteSQL(ctx context.Context, t *Transaction, query string, params map[string]engine.ParamValue) (*engine.Result, error) {
	return engine.ExecuteSQL(ctx, t.Session.Database, t.SQLTx, query, params)
}

// Read performs a point/range read.
func Read(ctx context.Context, t *Transaction, req *engine.ReadRequest) (*engine.Result, error) {
	return engine.Read(ctx, t.Session.Database, t.SQLTx, req)
}

// ToProto converts a session to its proto representation.
func (s *Session) ToProto() *spannerpb.Session {
	return &spannerpb.Session{
		Name:       s.Name,
		CreateTime: timestamppb.New(s.CreatedAt),
	}
}

// EncodeParams converts a Spanner params map (value + type) into engine.ParamValue.
func EncodeParams(vals map[string]*structpb.Value, types map[string]*spannerpb.Type) map[string]engine.ParamValue {
	out := map[string]engine.ParamValue{}
	for k, v := range vals {
		out[k] = engine.ParamValue{Value: v, Type: types[k]}
	}
	return out
}

// ---- status helpers (gRPC status errors) ----

func statusNotFound(format string, a ...any) error {
	return status.Errorf(codes.NotFound, format, a...)
}
func statusAborted(format string, a ...any) error {
	return status.Errorf(codes.Aborted, format, a...)
}
func statusFailedPrecondition(format string, a ...any) error {
	return status.Errorf(codes.FailedPrecondition, format, a...)
}
