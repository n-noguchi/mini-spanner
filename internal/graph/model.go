// Package graph implements Spanner Graph: CREATE PROPERTY GRAPH DDL and GQL
// GRAPH_TABLE(MATCH ...) query translation into SQL joins.
package graph

import (
	"fmt"
	"strings"
)

// PropertyGraph is the parsed definition of a CREATE PROPERTY GRAPH statement.
type PropertyGraph struct {
	Name     string
	Nodes    []NodeTable
	Edges    []EdgeTable
}

// NodeTable maps a physical table to a graph node label.
type NodeTable struct {
	Table   string
	Alias   string // AS alias (defaults to Table)
	Labels  []string
	KeyCols []string
}

// EdgeTable maps a physical table to a graph edge.
type EdgeTable struct {
	Table       string
	Alias       string
	Labels      []string
	SourceTable string
	SourceCols  []string // KEY (...)
	TargetTable string
	TargetCols  []string // REFERENCES target(key)
}

// FindNode returns the node table with the given label (case-insensitive).
func (p *PropertyGraph) FindNode(label string) *NodeTable {
	for i := range p.Nodes {
		for _, l := range p.Nodes[i].Labels {
			if strings.EqualFold(l, label) {
				return &p.Nodes[i]
			}
		}
	}
	return nil
}

// FindEdge returns the edge table with the given label (case-insensitive).
func (p *PropertyGraph) FindEdge(label string) *EdgeTable {
	for i := range p.Edges {
		for _, l := range p.Edges[i].Labels {
			if strings.EqualFold(l, label) {
				return &p.Edges[i]
			}
		}
	}
	return nil
}

// ParseCreatePropertyGraph parses a CREATE PROPERTY GRAPH statement.
// Supported (simplified) syntax:
//
//	CREATE PROPERTY GRAPH <name>
//	NODE TABLES ( <tbl> [AS <alias>] [LABEL <label>], ... )
//	EDGE TABLES ( <tbl> [AS <alias>] [LABEL <label>]
//	    SOURCE KEY (<cols>) REFERENCES <node>(<cols>)
//	    DESTINATION KEY (<cols>) REFERENCES <node>(<cols>)
//	, ... )
func ParseCreatePropertyGraph(stmt string) (*PropertyGraph, error) {
	p := &parser{src: stmt}
	if err := p.tokenize(); err != nil {
		return nil, err
	}
	pg := &PropertyGraph{}
	// CREATE PROPERTY GRAPH name
	if err := p.expectKW("CREATE"); err != nil {
		return nil, err
	}
	if err := p.expectKW("PROPERTY"); err != nil {
		return nil, err
	}
	if err := p.expectKW("GRAPH"); err != nil {
		return nil, err
	}
	name, err := p.ident()
	if err != nil {
		return nil, err
	}
	pg.Name = name

	for p.cur().kind != tkEOF {
		switch p.cur().text {
		case "NODE":
			p.next()
			if err := p.expectKW("TABLES"); err != nil {
				return nil, err
			}
			if err := p.parseNodeTables(pg); err != nil {
				return nil, err
			}
		case "EDGE":
			p.next()
			if err := p.expectKW("TABLES"); err != nil {
				return nil, err
			}
			if err := p.parseEdgeTables(pg); err != nil {
				return nil, err
			}
		default:
			return nil, fmt.Errorf("unexpected %q in property graph", p.cur().text)
		}
	}
	return pg, nil
}

func (p *parser) parseNodeTables(pg *PropertyGraph) error {
	if err := p.expectPunct("("); err != nil {
		return err
	}
	for {
		nt := NodeTable{}
		tbl, err := p.ident()
		if err != nil {
			return err
		}
		nt.Table = tbl
		nt.Alias = tbl
		if p.acceptKW("AS") {
			a, err := p.ident()
			if err != nil {
				return err
			}
			nt.Alias = a
		}
		if p.acceptKW("LABEL") {
			l, err := p.ident()
			if err != nil {
				return err
			}
			nt.Labels = []string{l}
		} else if p.acceptKW("PROPERTIES") {
			// PROPERTIES (col, ...) - skip until close paren, then optional LABEL.
			_ = p.skipParens()
			if p.acceptKW("LABEL") {
				l, err := p.ident()
				if err != nil {
					return err
				}
				nt.Labels = []string{l}
			}
		}
		// KEY clause optional.
		if p.acceptKW("KEY") {
			cols, err := p.parseParenList()
			if err != nil {
				return err
			}
			nt.KeyCols = cols
		}
		pg.Nodes = append(pg.Nodes, nt)
		if !p.acceptPunct(",") {
			break
		}
	}
	return p.expectPunct(")")
}

func (p *parser) parseEdgeTables(pg *PropertyGraph) error {
	if err := p.expectPunct("("); err != nil {
		return err
	}
	for {
		et := EdgeTable{}
		tbl, err := p.ident()
		if err != nil {
			return err
		}
		et.Table = tbl
		et.Alias = tbl
		if p.acceptKW("AS") {
			a, err := p.ident()
			if err != nil {
				return err
			}
			et.Alias = a
		}
		if p.acceptKW("LABEL") {
			l, err := p.ident()
			if err != nil {
				return err
			}
			et.Labels = []string{l}
		}
		// SOURCE KEY (...) REFERENCES node(...)
		for {
			role := ""
			if p.acceptKW("SOURCE") {
				role = "source"
			} else if p.acceptKW("DESTINATION") {
				role = "target"
			} else {
				break
			}
			if err := p.expectKW("KEY"); err != nil {
				return err
			}
			scols, err := p.parseParenList()
			if err != nil {
				return err
			}
			if err := p.expectKW("REFERENCES"); err != nil {
				return err
			}
			nt, err := p.ident()
			if err != nil {
				return err
			}
			tcols, err := p.parseParenList()
			if err != nil {
				return err
			}
			_ = tcols
			if role == "source" {
				et.SourceTable = nt
				et.SourceCols = scols
			} else {
				et.TargetTable = nt
				et.TargetCols = scols
			}
		}
		pg.Edges = append(pg.Edges, et)
		if !p.acceptPunct(",") {
			break
		}
	}
	return p.expectPunct(")")
}

func (p *parser) parseParenList() ([]string, error) {
	if err := p.expectPunct("("); err != nil {
		return nil, err
	}
	var out []string
	for {
		id, err := p.ident()
		if err != nil {
			return nil, err
		}
		out = append(out, id)
		if !p.acceptPunct(",") {
			break
		}
	}
	return out, p.expectPunct(")")
}
