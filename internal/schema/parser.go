package schema

import (
	"fmt"
	"strings"
	"unicode"

	"cloud.google.com/go/spanner/apiv1/spannerpb"

	"mini-spanner/internal/graph"
)

// ParseDDL parses a set of Spanner DDL statements and applies them to the
// given database schema, returning the updated schema.
func ParseDDL(base *Database, statements []string) (*Database, error) {
	db := base.Clone()
	if db == nil {
		db = &Database{}
	}
	for _, stmt := range statements {
		trimmed := strings.TrimSpace(stmt)
		if trimmed == "" {
			continue
		}
		upper := strings.ToUpper(trimmed)
		switch {
		case strings.HasPrefix(upper, "CREATE VECTOR INDEX"),
			strings.HasPrefix(upper, "CREATE TOKEN INDEX"),
			strings.HasPrefix(upper, "CREATE SEARCH INDEX"),
			strings.HasPrefix(upper, "CREATE INVERTED"):
			// Index-only metadata; search is function-based. Record and skip.
			db.DDLMessages = append(db.DDLMessages, trimmed)
			continue
		case strings.HasPrefix(upper, "DROP VECTOR INDEX"),
			strings.HasPrefix(upper, "DROP TOKEN INDEX"),
			strings.HasPrefix(upper, "DROP SEARCH INDEX"):
			db.DDLMessages = append(db.DDLMessages, trimmed)
			continue
		case strings.HasPrefix(upper, "CREATE PROPERTY GRAPH"):
			pg, err := graph.ParseCreatePropertyGraph(trimmed)
			if err != nil {
				return nil, fmt.Errorf("property graph: %w", err)
			}
			db.PropertyGraphs = append(db.PropertyGraphs, pg)
			db.DDLMessages = append(db.DDLMessages, trimmed)
			continue
		case strings.HasPrefix(upper, "DROP PROPERTY GRAPH"):
			name := extractDropTarget(trimmed, "DROP PROPERTY GRAPH")
			var out []*graph.PropertyGraph
			for _, pg := range db.PropertyGraphs {
				if !strings.EqualFold(pg.Name, name) {
					out = append(out, pg)
				}
			}
			db.PropertyGraphs = out
			db.DDLMessages = append(db.DDLMessages, trimmed)
			continue
		}
		p, err := newParser(trimmed)
		if err != nil {
			return nil, err
		}
		if err := p.apply(db); err != nil {
			return nil, fmt.Errorf("DDL error in %q: %w", truncate(trimmed, 60), err)
		}
		db.DDLMessages = append(db.DDLMessages, trimmed)
	}
	return db, nil
}

// extractDropTarget returns the object name after the given prefix.
func extractDropTarget(stmt, prefix string) string {
	rest := strings.TrimSpace(stmt[len(prefix):])
	rest = strings.TrimLeft(rest, " ")
	for i, r := range rest {
		if r == ' ' || r == ';' {
			return strings.Trim(rest[:i], "`")
		}
	}
	return strings.Trim(rest, "`")
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}

// ---------------- Tokenizer ----------------

type tokenKind int

const (
	tkEOF tokenKind = iota
	tkIdent
	tkKeyword
	tkNumber
	tkString
	tkPunct
	tkBacktickIdent
)

type token struct {
	kind tokenKind
	text string
}

type parser struct {
	src  string
	pos  int
	toks []token
	cur  int
}

func newParser(src string) (*parser, error) {
	p := &parser{src: src}
	if err := p.tokenize(); err != nil {
		return nil, err
	}
	return p, nil
}

func (p *parser) tokenize() error {
	s := p.src
	i := 0
	for i < len(s) {
		ch := s[i]
		// whitespace
		if ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r' {
			i++
			continue
		}
		// line comment
		if ch == '-' && i+1 < len(s) && s[i+1] == '-' {
			for i < len(s) && s[i] != '\n' {
				i++
			}
			continue
		}
		// block comment
		if ch == '/' && i+1 < len(s) && s[i+1] == '*' {
			i += 2
			for i+1 < len(s) && !(s[i] == '*' && s[i+1] == '/') {
				i++
			}
			i += 2
			continue
		}
		// string literal
		if ch == '\'' {
			start := i + 1
			i++
			var b strings.Builder
			for i < len(s) {
				if s[i] == '\'' {
					if i+1 < len(s) && s[i+1] == '\'' {
						b.WriteByte('\'')
						i += 2
						continue
					}
					break
				}
				b.WriteByte(s[i])
				i++
			}
			i++ // closing quote
			_ = start
			p.toks = append(p.toks, token{kind: tkString, text: b.String()})
			continue
		}
		// backtick identifier
		if ch == '`' {
			i++
			start := i
			for i < len(s) && s[i] != '`' {
				i++
			}
			p.toks = append(p.toks, token{kind: tkBacktickIdent, text: s[start:i]})
			i++
			continue
		}
		// number
		if ch >= '0' && ch <= '9' {
			start := i
			for i < len(s) && (s[i] == '.' || (s[i] >= '0' && s[i] <= '9')) {
				i++
			}
			p.toks = append(p.toks, token{kind: tkNumber, text: s[start:i]})
			continue
		}
		// identifier / keyword
		if isIdentStart(rune(ch)) {
			start := i
			for i < len(s) && isIdentPart(rune(s[i])) {
				i++
			}
			word := s[start:i]
			if isKeyword(word) {
				p.toks = append(p.toks, token{kind: tkKeyword, text: strings.ToUpper(word)})
			} else {
				p.toks = append(p.toks, token{kind: tkIdent, text: word})
			}
			continue
		}
		// punctuation (single or multi-char)
		p.toks = append(p.toks, token{kind: tkPunct, text: string(ch)})
		i++
	}
	return nil
}

func isIdentStart(r rune) bool {
	return r == '_' || unicode.IsLetter(r)
}

func isIdentPart(r rune) bool {
	return r == '_' || r == '$' || unicode.IsLetter(r) || unicode.IsDigit(r)
}

func isKeyword(w string) bool {
	switch strings.ToUpper(w) {
	case "CREATE", "TABLE", "ALTER", "DROP", "ADD", "COLUMN", "PRIMARY", "KEY",
		"INTERLEAVE", "IN", "PARENT", "ON", "DELETE", "CASCADE", "ACTION", "NOT", "NULL",
		"OPTIONS", "AS", "STORED", "INDEX", "UNIQUE", "NULL_FILTERED", "STORING",
		"BOOL", "INT64", "FLOAT32", "FLOAT64", "NUMERIC", "STRING", "BYTES", "JSON",
		"TIMESTAMP", "DATE", "ARRAY", "MAX", "ALLOW_COMMIT_TIMESTAMP", "TRUE", "FALSE",
		"TOKENLIST",
		"CHANGE", "STREAM", "FOR", "ALL", "TYPE", "RETENTION", "PERIOD",
		"EXCLUDE", "INSERT", "UPDATE", "TTL", "DELETES", "ALLOW", "TRANSACTION", "EXCLUSION",
		"ROW", "DELETION", "POLICY", "OLDER_THAN", "INTERVAL", "DAY", "DAYS",
		"GROUPS", "SYNC", "FILTER", "FROM", "VALUE", "CAPTURE", "SET":
		return true
	}
	return false
}

// ---------------- Token helpers ----------------

func (p *parser) peek() token {
	if p.cur >= len(p.toks) {
		return token{kind: tkEOF}
	}
	return p.toks[p.cur]
}

func (p *parser) next() token {
	t := p.peek()
	if t.kind != tkEOF {
		p.cur++
	}
	return t
}

func (p *parser) acceptKW(words ...string) bool {
	t := p.peek()
	if t.kind == tkKeyword {
		for _, w := range words {
			if t.text == w {
				p.next()
				return true
			}
		}
	}
	return false
}

func (p *parser) expectKW(w string) error {
	if !p.acceptKW(w) {
		return fmt.Errorf("expected keyword %s, got %q", w, p.peek().text)
	}
	return nil
}

func (p *parser) acceptPunct(s string) bool {
	t := p.peek()
	if t.kind == tkPunct && t.text == s {
		p.next()
		return true
	}
	return false
}

func (p *parser) expectPunct(s string) error {
	if !p.acceptPunct(s) {
		return fmt.Errorf("expected %q, got %q", s, p.peek().text)
	}
	return nil
}

func (p *parser) ident() (string, error) {
	t := p.peek()
	switch t.kind {
	case tkIdent:
		p.next()
		return t.text, nil
	case tkBacktickIdent:
		p.next()
		return t.text, nil
	case tkKeyword:
		// allow keywords that double as identifiers in some contexts.
		p.next()
		return t.text, nil
	default:
		return "", fmt.Errorf("expected identifier, got %q", t.text)
	}
}

// ---------------- Statement dispatch ----------------

func (p *parser) apply(db *Database) error {
	t := p.peek()
	if t.kind != tkKeyword {
		return fmt.Errorf("expected statement keyword, got %q", t.text)
	}
	switch t.text {
	case "CREATE":
		p.next()
		if p.acceptKW("TABLE") {
			return p.createTable(db)
		}
		if p.acceptKW("UNIQUE") || p.acceptKW("NULL_FILTERED") || p.acceptKW("INDEX") {
			return p.createIndex(db)
		}
		if p.acceptKW("CHANGE") {
			if err := p.expectKW("STREAM"); err != nil {
				return err
			}
			return p.createChangeStream(db)
		}
		return fmt.Errorf("unsupported CREATE statement: %q", p.peek().text)
	case "ALTER":
		p.next()
		if err := p.expectKW("TABLE"); err != nil {
			return err
		}
		return p.alterTable(db)
	case "DROP":
		p.next()
		if p.acceptKW("TABLE") {
			return p.dropTable(db)
		}
		if p.acceptKW("INDEX") {
			return p.dropIndex(db)
		}
		if p.acceptKW("CHANGE") {
			if err := p.expectKW("STREAM"); err != nil {
				return err
			}
			return p.dropChangeStream(db)
		}
		return fmt.Errorf("unsupported DROP statement: %q", p.peek().text)
	default:
		return fmt.Errorf("unsupported statement %q", t.text)
	}
}

// ---------------- CREATE TABLE ----------------

func (p *parser) createTable(db *Database) error {
	name, err := p.ident()
	if err != nil {
		return err
	}
	if db.FindTable(name) != nil {
		return fmt.Errorf("table %s already exists", name)
	}
	if err := p.expectPunct("("); err != nil {
		return err
	}
	tbl := &Table{Name: name}
	// Column list. Spanner allows two styles:
	//   (a) CREATE TABLE T (col1, ..., PRIMARY KEY (k))       // PK inside
	//   (b) CREATE TABLE T (col1, ...) PRIMARY KEY (k)        // PK outside
	for {
		tok := p.peek()
		if tok.kind == tkPunct && tok.text == ")" {
			break
		}
		if tok.kind == tkKeyword && tok.text == "PRIMARY" {
			break
		}
		col, err := p.parseColumn()
		if err != nil {
			return err
		}
		tbl.Columns = append(tbl.Columns, col)
		if !p.acceptPunct(",") {
			break
		}
	}
	// Optional PRIMARY KEY inside the column list.
	pkInside := false
	if p.peek().kind == tkKeyword && p.peek().text == "PRIMARY" {
		pkInside = true
		if err := p.parsePrimaryKey(tbl); err != nil {
			return err
		}
	}
	// Closing parenthesis of the column list.
	if err := p.expectPunct(")"); err != nil {
		return err
	}
	// Optional PRIMARY KEY outside the column list.
	if !pkInside && p.peek().kind == tkKeyword && p.peek().text == "PRIMARY" {
		if err := p.parsePrimaryKey(tbl); err != nil {
			return err
		}
	}
	// optional trailing comma then INTERLEAVE IN PARENT
	p.acceptPunct(",")
	for p.peek().kind == tkKeyword && p.peek().text == "INTERLEAVE" {
		p.next()
		if err := p.expectKW("IN"); err != nil {
			return err
		}
		if err := p.expectKW("PARENT"); err != nil {
			return err
		}
		parent, err := p.ident()
		if err != nil {
			return err
		}
		tbl.Parent = parent
		if p.acceptKW("ON") {
			if err := p.expectKW("DELETE"); err != nil {
				return err
			}
			if p.acceptKW("CASCADE") {
				tbl.OnDelete = "CASCADE"
			} else if p.acceptKW("NO") {
				if err := p.expectKW("ACTION"); err != nil {
					return err
				}
				tbl.OnDelete = "NO_ACTION"
			}
		}
	}
	// ROW DELETION POLICY
	if p.peek().kind == tkKeyword && p.peek().text == "ROW" {
		p.next()
		if err := p.expectKW("DELETION"); err != nil {
			return err
		}
		if err := p.expectKW("POLICY"); err != nil {
			return err
		}
		if err := p.expectPunct("("); err != nil {
			return err
		}
		if err := p.expectKW("OLDER_THAN"); err != nil {
			return err
		}
		if err := p.expectPunct("("); err != nil {
			return err
		}
		col, _ := p.ident()
		intv := p.peek().text
		p.next()
		_ = p.acceptKW("INTERVAL")
		_ = p.acceptKW("DAYS")
		if err := p.expectPunct(")"); err != nil {
			return err
		}
		if err := p.expectPunct(")"); err != nil {
			return err
		}
		tbl.RowDeletionPolicy = &RowDeletionPolicy{Column: col, OlderThan: intv}
	}
	db.Tables = append(db.Tables, tbl)
	return nil
}

func (p *parser) parseColumn() (*Column, error) {
	name, err := p.ident()
	if err != nil {
		return nil, err
	}
	t, err := p.parseType()
	if err != nil {
		return nil, err
	}
	col := &Column{Name: name, Type: t}
	for {
		if p.acceptKW("NOT") {
			if err := p.expectKW("NULL"); err != nil {
				return nil, err
			}
			col.NotNull = true
			continue
		}
		// OPTIONS (...)
		if p.peek().kind == tkKeyword && p.peek().text == "OPTIONS" {
			p.next()
			if err := p.parseColumnOptions(col); err != nil {
				return nil, err
			}
			continue
		}
		// AS (expr) STORED
		if p.acceptKW("AS") {
			if err := p.expectPunct("("); err != nil {
				return nil, err
			}
			depth := 1
			var b strings.Builder
			for p.cur < len(p.toks) && depth > 0 {
				tk := p.next()
				if tk.kind == tkPunct && tk.text == "(" {
					depth++
				}
				if tk.kind == tkPunct && tk.text == ")" {
					depth--
					if depth == 0 {
						break
					}
				}
				if b.Len() > 0 {
					b.WriteByte(' ')
				}
				b.WriteString(tk.text)
			}
			col.GeneratedExpr = b.String()
			_ = p.acceptKW("STORED")
			continue
		}
		break
	}
	return col, nil
}

func (p *parser) parseColumnOptions(col *Column) error {
	if err := p.expectPunct("("); err != nil {
		return err
	}
	for {
		opt, err := p.ident()
		if err != nil {
			return err
		}
		if err := p.expectPunct("="); err != nil {
			return err
		}
		val := p.next().text
		switch strings.ToUpper(opt) {
		case "ALLOW_COMMIT_TIMESTAMP":
			col.AllowCommitTimestamp = strings.EqualFold(val, "TRUE")
		}
		if !p.acceptPunct(",") {
			break
		}
	}
	return p.expectPunct(")")
}

// parseType parses a Spanner type descriptor.
func (p *parser) parseType() (*spannerpb.Type, error) {
	t := p.peek()
	if t.kind != tkKeyword {
		return nil, fmt.Errorf("expected type, got %q", t.text)
	}
	p.next()
	base := &spannerpb.Type{}
	switch t.text {
	case "BOOL":
		base.Code = spannerpb.TypeCode_BOOL
	case "INT64":
		base.Code = spannerpb.TypeCode_INT64
	case "FLOAT32":
		base.Code = spannerpb.TypeCode_FLOAT32
	case "FLOAT64":
		base.Code = spannerpb.TypeCode_FLOAT64
	case "NUMERIC":
		base.Code = spannerpb.TypeCode_NUMERIC
	case "JSON":
		base.Code = spannerpb.TypeCode_JSON
	case "TIMESTAMP":
		base.Code = spannerpb.TypeCode_TIMESTAMP
	case "DATE":
		base.Code = spannerpb.TypeCode_DATE
	case "STRING":
		base.Code = spannerpb.TypeCode_STRING
		// optional (length) or (MAX)
		if p.acceptPunct("(") {
			_ = p.next() // length or MAX
			if err := p.expectPunct(")"); err != nil {
				return nil, err
			}
		}
	case "TOKENLIST":
		base.Code = spannerpb.TypeCode_STRING
	case "BYTES":
		base.Code = spannerpb.TypeCode_BYTES
		if p.acceptPunct("(") {
			_ = p.next()
			if err := p.expectPunct(")"); err != nil {
				return nil, err
			}
		}
	case "ARRAY":
		if err := p.expectPunct("<"); err != nil {
			return nil, err
		}
		inner, err := p.parseType()
		if err != nil {
			return nil, err
		}
		if err := p.expectPunct(">"); err != nil {
			return nil, err
		}
		base.Code = spannerpb.TypeCode_ARRAY
		base.ArrayElementType = inner
	default:
		return nil, fmt.Errorf("unknown type %q", t.text)
	}
	return base, nil
}

// parsePrimaryKey parses "PRIMARY KEY ( col [ASC|DESC], ... )" and marks the
// primary-key columns on the given table.
func (p *parser) parsePrimaryKey(tbl *Table) error {
	if err := p.expectKW("PRIMARY"); err != nil {
		return err
	}
	if err := p.expectKW("KEY"); err != nil {
		return err
	}
	if err := p.expectPunct("("); err != nil {
		return err
	}
	for {
		cn, err := p.ident()
		if err != nil {
			return err
		}
		order := "ASC"
		if p.acceptKW("DESC") {
			order = "DESC"
		} else if p.acceptKW("ASC") {
			order = "ASC"
		}
		if c := tbl.ColumnByName(cn); c != nil {
			c.IsPrimaryKey = true
			c.PrimaryKeyOrder = order
		}
		if !p.acceptPunct(",") {
			break
		}
	}
	return p.expectPunct(")")
}

// ---------------- ALTER TABLE ----------------

func (p *parser) alterTable(db *Database) error {
	name, err := p.ident()
	if err != nil {
		return err
	}
	tbl := db.FindTable(name)
	if tbl == nil {
		return fmt.Errorf("table %s not found", name)
	}
	if p.acceptKW("ADD") {
		_ = p.acceptKW("COLUMN")
		col, err := p.parseColumn()
		if err != nil {
			return err
		}
		tbl.Columns = append(tbl.Columns, col)
		return nil
	}
	if p.acceptKW("DROP") {
		if err := p.expectKW("COLUMN"); err != nil {
			return err
		}
		cn, err := p.ident()
		if err != nil {
			return err
		}
		var out []*Column
		for _, c := range tbl.Columns {
			if !strings.EqualFold(c.Name, cn) {
				out = append(out, c)
			}
		}
		tbl.Columns = out
		return nil
	}
	if p.acceptKW("RENAME") {
		if err := p.expectKW("TO"); err != nil {
			return err
		}
		nn, err := p.ident()
		if err != nil {
			return err
		}
		tbl.Name = nn
		return nil
	}
	return fmt.Errorf("unsupported ALTER TABLE near %q", p.peek().text)
}

// ---------------- DROP TABLE ----------------

func (p *parser) dropTable(db *Database) error {
	name, err := p.ident()
	if err != nil {
		return err
	}
	var out []*Table
	for _, t := range db.Tables {
		if !strings.EqualFold(t.Name, name) {
			out = append(out, t)
		}
	}
	db.Tables = out
	return nil
}

// ---------------- CREATE INDEX ----------------

func (p *parser) createIndex(db *Database) error {
	// We may have consumed UNIQUE or NULL_FILTERED already in dispatch. But to be
	// safe, accept either here as well.
	unique := false
	nullFiltered := false
	for {
		if p.acceptKW("UNIQUE") {
			unique = true
			continue
		}
		if p.acceptKW("NULL_FILTERED") {
			nullFiltered = true
			continue
		}
		break
	}
	if err := p.expectKW("INDEX"); err != nil {
		return err
	}
	_ = p.acceptKW("IF") // IF NOT EXISTS
	_ = p.acceptKW("NOT")
	_ = p.acceptKW("EXISTS")
	name, err := p.ident()
	if err != nil {
		return err
	}
	if err := p.expectKW("ON"); err != nil {
		return err
	}
	tableName, err := p.ident()
	if err != nil {
		return err
	}
	idx := &Index{Name: name, Table: tableName, Unique: unique, NullFiltered: nullFiltered}
	if err := p.expectPunct("("); err != nil {
		return err
	}
	for {
		cn, err := p.ident()
		if err != nil {
			return err
		}
		order := "ASC"
		if p.acceptKW("DESC") {
			order = "DESC"
		} else if p.acceptKW("ASC") {
			order = "ASC"
		}
		idx.Columns = append(idx.Columns, IndexColumn{Name: cn, Order: order})
		if !p.acceptPunct(",") {
			break
		}
	}
	if err := p.expectPunct(")"); err != nil {
		return err
	}
	if p.acceptKW("STORING") {
		if err := p.expectPunct("("); err != nil {
			return err
		}
		for {
			cn, err := p.ident()
			if err != nil {
				return err
			}
			idx.Storing = append(idx.Storing, cn)
			if !p.acceptPunct(",") {
				break
			}
		}
		if err := p.expectPunct(")"); err != nil {
			return err
		}
	}
	if p.acceptKW("INTERLEAVE") {
		if err := p.expectKW("IN"); err != nil {
			return err
		}
		idx.InterleaveIn, _ = p.ident()
	}
	db.Indexes = append(db.Indexes, idx)
	return nil
}

// ---------------- DROP INDEX ----------------

func (p *parser) dropIndex(db *Database) error {
	_ = p.acceptKW("IF")
	_ = p.acceptKW("EXISTS")
	name, err := p.ident()
	if err != nil {
		return err
	}
	var out []*Index
	for _, i := range db.Indexes {
		if !strings.EqualFold(i.Name, name) {
			out = append(out, i)
		}
	}
	db.Indexes = out
	return nil
}

// ---------------- CREATE CHANGE STREAM ----------------

func (p *parser) createChangeStream(db *Database) error {
	name, err := p.ident()
	if err != nil {
		return err
	}
	cs := &ChangeStream{Name: name, ValueCaptureType: "OLD_AND_NEW_VALUES", RetentionPeriod: "7d"}
	if p.acceptKW("FOR") {
		if p.acceptKW("ALL") {
			cs.WatchAll = true
		} else {
			// FOR table(cols), table, ...
			for {
				tn, err := p.ident()
				if err != nil {
					return err
				}
				cst := ChangeStreamTable{Name: tn}
				if p.acceptPunct("(") {
					for {
						cn, err := p.ident()
						if err != nil {
							return err
						}
						cst.Columns = append(cst.Columns, cn)
						if !p.acceptPunct(",") {
							break
						}
					}
					if err := p.expectPunct(")"); err != nil {
						return err
					}
				}
				cs.WatchTables = append(cs.WatchTables, cst)
				if !p.acceptPunct(",") {
					break
				}
			}
		}
	}
	if p.acceptKW("OPTIONS") {
		if err := p.expectPunct("("); err != nil {
			return err
		}
		for {
			opt, err := p.ident()
			if err != nil {
				return err
			}
			if err := p.expectPunct("="); err != nil {
				return err
			}
			valTok := p.next()
			val := valTok.text
			switch strings.ToUpper(opt) {
			case "RETENTION_PERIOD":
				cs.RetentionPeriod = strings.Trim(val, "'")
			case "VALUE_CAPTURE_TYPE":
				cs.ValueCaptureType = strings.Trim(val, "'")
			case "EXCLUDE_TTL_DELETES":
				cs.ExcludeTTLDeletes = strings.EqualFold(val, "TRUE")
			case "EXCLUDE_INSERT":
				cs.ExcludeInsert = strings.EqualFold(val, "TRUE")
			case "EXCLUDE_UPDATE":
				cs.ExcludeUpdate = strings.EqualFold(val, "TRUE")
			case "EXCLUDE_DELETE":
				cs.ExcludeDelete = strings.EqualFold(val, "TRUE")
			case "ALLOW_TXN_EXCLUSION":
				cs.AllowTxnExclusion = strings.EqualFold(val, "TRUE")
			}
			if !p.acceptPunct(",") {
				break
			}
		}
		if err := p.expectPunct(")"); err != nil {
			return err
		}
	}
	db.ChangeStreams = append(db.ChangeStreams, cs)
	return nil
}

// ---------------- DROP CHANGE STREAM ----------------

func (p *parser) dropChangeStream(db *Database) error {
	name, err := p.ident()
	if err != nil {
		return err
	}
	var out []*ChangeStream
	for _, cs := range db.ChangeStreams {
		if !strings.EqualFold(cs.Name, name) {
			out = append(out, cs)
		}
	}
	db.ChangeStreams = out
	return nil
}

// TypeFromCode returns a fresh spannerpb.Type for a scalar code.
func TypeFromCode(code spannerpb.TypeCode) *spannerpb.Type {
	return &spannerpb.Type{Code: code}
}
