package graph

import (
	"fmt"
	"strings"
	"unicode"
)

type tokenKind int

const (
	tkEOF tokenKind = iota
	tkIdent
	tkKeyword
	tkPunct
)

type token struct {
	kind tokenKind
	text string
}

type parser struct {
	src  string
	toks []token
	pos  int
}

func (p *parser) tokenize() error {
	s := p.src
	i := 0
	for i < len(s) {
		ch := s[i]
		if ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r' {
			i++
			continue
		}
		if ch == '-' && i+1 < len(s) && s[i+1] == '-' {
			for i < len(s) && s[i] != '\n' {
				i++
			}
			continue
		}
		if ch == '/' && i+1 < len(s) && s[i+1] == '*' {
			i += 2
			for i+1 < len(s) && !(s[i] == '*' && s[i+1] == '/') {
				i++
			}
			i += 2
			continue
		}
		if ch == '\'' {
			start := i + 1
			i++
			var b strings.Builder
			for i < len(s) && s[i] != '\'' {
				b.WriteByte(s[i])
				i++
			}
			i++
			_ = start
			p.toks = append(p.toks, token{kind: tkIdent, text: b.String()})
			continue
		}
		if ch == '`' {
			i++
			start := i
			for i < len(s) && s[i] != '`' {
				i++
			}
			p.toks = append(p.toks, token{kind: tkIdent, text: s[start:i]})
			i++
			continue
		}
		if isIdentStart(rune(ch)) {
			start := i
			for i < len(s) && isIdentPart(rune(s[i])) {
				i++
			}
			word := s[start:i]
			if isGraphKeyword(word) {
				p.toks = append(p.toks, token{kind: tkKeyword, text: strings.ToUpper(word)})
			} else {
				p.toks = append(p.toks, token{kind: tkIdent, text: word})
			}
			continue
		}
		p.toks = append(p.toks, token{kind: tkPunct, text: string(ch)})
		i++
	}
	return nil
}

func isIdentStart(r rune) bool { return r == '_' || unicode.IsLetter(r) }
func isIdentPart(r rune) bool  { return r == '_' || r == '$' || unicode.IsLetter(r) || unicode.IsDigit(r) }

func isGraphKeyword(w string) bool {
	switch strings.ToUpper(w) {
	case "CREATE", "PROPERTY", "GRAPH", "NODE", "NODES", "EDGE", "EDGES", "TABLES",
		"AS", "LABEL", "LABELS", "PROPERTIES", "KEY", "REFERENCES", "SOURCE",
		"DESTINATION", "ALL", "EXCEPT", "ARE":
		return true
	}
	return false
}

func (p *parser) cur() token {
	if p.pos >= len(p.toks) {
		return token{kind: tkEOF}
	}
	return p.toks[p.pos]
}

func (p *parser) next() {
	if p.pos < len(p.toks) {
		p.pos++
	}
}

func (p *parser) acceptKW(w string) bool {
	if t := p.cur(); t.kind == tkKeyword && t.text == w {
		p.next()
		return true
	}
	return false
}

func (p *parser) expectKW(w string) error {
	if !p.acceptKW(w) {
		return fmt.Errorf("expected keyword %s, got %q", w, p.cur().text)
	}
	return nil
}

func (p *parser) acceptPunct(s string) bool {
	if t := p.cur(); t.kind == tkPunct && t.text == s {
		p.next()
		return true
	}
	return false
}

func (p *parser) expectPunct(s string) error {
	if !p.acceptPunct(s) {
		return fmt.Errorf("expected %q, got %q", s, p.cur().text)
	}
	return nil
}

func (p *parser) ident() (string, error) {
	t := p.cur()
	if t.kind == tkIdent || t.kind == tkKeyword {
		p.next()
		return t.text, nil
	}
	return "", fmt.Errorf("expected identifier, got %q", t.text)
}

func (p *parser) skipParens() error {
	if err := p.expectPunct("("); err != nil {
		return err
	}
	depth := 1
	for depth > 0 && p.cur().kind != tkEOF {
		t := p.cur()
		if t.kind == tkPunct && t.text == "(" {
			depth++
		}
		if t.kind == tkPunct && t.text == ")" {
			depth--
		}
		p.next()
	}
	return nil
}
