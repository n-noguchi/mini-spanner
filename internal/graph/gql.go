package graph

import (
	"fmt"
	"regexp"
	"strings"
)

// TranslateGraphQuery converts a Spanner GRAPH_TABLE(...) query into an
// equivalent SQL SELECT over the node and edge tables. Supported pattern:
//
//	SELECT <projection> FROM GRAPH_TABLE(<graph>
//	  MATCH (<srcVar>[:<SrcLabel>])-[<edgeVar>[:<EdgeLabel>]]->(<dstVar>[:<DstLabel>])
//	  [WHERE <predicate>]
//	  RETURN <returnCols>
//	)
//
// Variable references in WHERE/RETURN (e.g. `n.FirstName`) are rewritten to
// `<alias>.<col>` against the underlying table aliases.
func TranslateGraphQuery(sql string, pg *PropertyGraph) (string, bool, error) {
	// Detect a GRAPH_TABLE( call anywhere in the query.
	m := graphTableRe.FindStringSubmatchIndex(sql)
	if m == nil {
		return sql, false, nil
	}
	// Extract the inner content between GRAPH_TABLE( and the matching closing ).
	start := m[0] + len("GRAPH_TABLE")
	inner, end, err := extractParen(sql, start)
	if err != nil {
		return "", true, fmt.Errorf("GRAPH_TABLE parse: %w", err)
	}
	// Replace the entire query (outer SELECT ... FROM GRAPH_TABLE(...)) with the
	// translated SQL built from MATCH/RETURN inside GRAPH_TABLE. Any trailing
	// suffix (e.g. ORDER BY, LIMIT) is preserved.
	suffix := strings.TrimSpace(sql[end:])
	translated, err := translateGraphTableInner(inner, pg)
	if err != nil {
		return "", true, err
	}
	out := translated
	if suffix != "" {
		out += " " + suffix
	}
	return strings.TrimSpace(out), true, nil
}

var graphTableRe = regexp.MustCompile(`(?i)\bGRAPH_TABLE\s*\(`)

// extractParen returns the substring inside the parentheses starting at index
// `open` (which points at '('), and the index just past the matching ')'.
func extractParen(s string, open int) (string, int, error) {
	if open >= len(s) || s[open] != '(' {
		return "", 0, fmt.Errorf("expected '(' at %d", open)
	}
	depth := 0
	for i := open; i < len(s); i++ {
		switch s[i] {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				return s[open+1 : i], i + 1, nil
			}
		}
	}
	return "", 0, fmt.Errorf("unbalanced parentheses")
}

// translateGraphTableInner parses the body of GRAPH_TABLE(...) and returns SQL.
func translateGraphTableInner(inner string, pg *PropertyGraph) (string, error) {
	body := strings.TrimSpace(inner)
	// Must start with the property graph name.
	gnameRe := regexp.MustCompile(`^\s*[A-Za-z_][A-Za-z0-9_]*`)
	nm := gnameRe.FindString(body)
	if nm == "" {
		return "", fmt.Errorf("expected property graph name")
	}
	body = strings.TrimSpace(body[len(nm):])
	if !strings.EqualFold(nm, pg.Name) {
		return "", fmt.Errorf("unknown property graph %q", nm)
	}

	// Find MATCH ... and RETURN ... segments.
	matchRe := regexp.MustCompile(`(?is)\bMATCH\b(.*?)(\bRETURN\b(.*))?$`)
	m := matchRe.FindStringSubmatch(body)
	if m == nil {
		return "", fmt.Errorf("GRAPH_TABLE requires MATCH ... RETURN ...")
	}
	pattern := strings.TrimSpace(m[1])
	returnClause := ""
	if m[3] != "" {
		returnClause = strings.TrimSpace(m[3])
	}

	var whereClause string
	if wre := regexp.MustCompile(`(?is)\bWHERE\b(.*?)$`); wre.MatchString(pattern) {
		wm := wre.FindStringSubmatch(pattern)
		whereClause = strings.TrimSpace(wm[1])
		pattern = wre.ReplaceAllString(pattern, "")
		pattern = strings.TrimSpace(pattern)
	}

	srcVar, srcLabel, edgeVar, edgeLabel, dstVar, dstLabel, err := parsePattern(pattern)
	if err != nil {
		return "", err
	}

	// Resolve aliases for nodes/edges.
	srcAlias := resolveNodeAlias(pg, srcLabel)
	dstAlias := resolveNodeAlias(pg, dstLabel)
	edgeAlias := resolveEdgeAlias(pg, edgeLabel)
	if srcAlias == "" {
		return "", fmt.Errorf("no node table for label %q", srcLabel)
	}
	edge := findEdge(pg, edgeLabel)
	if edgeAlias == "" && edgeLabel != "" {
		return "", fmt.Errorf("no edge table for label %q", edgeLabel)
	}
	// If the destination node has no explicit label, derive it from the edge's
	// target reference.
	if dstAlias == "" && edge != nil {
		dstAlias = edge.TargetTable
	}
	if dstAlias == "" {
		return "", fmt.Errorf("no node table for destination")
	}

	var selects []string
	var froms []string
	var wheres []string

	// Projection: rewrite var.col references.
	rewrittenReturn := rewriteVars(returnClause, map[string]string{
		srcVar: srcAlias, dstVar: dstAlias, edgeVar: edgeAlias,
	})
	if rewrittenReturn == "" {
		rewrittenReturn = "*"
	}
	selects = append(selects, rewrittenReturn)

	// If source and destination resolve to the same physical table, give the
	// destination a distinct alias to avoid ambiguous-column errors.
	dstAliasResolved := dstAlias
	if dstAliasResolved == srcAlias {
		dstAliasResolved = dstAlias + "_dst"
	}

	froms = append(froms, fmt.Sprintf("%q AS %q", srcAlias, srcAlias))

	if edgeAlias != "" {
		froms = append(froms, fmt.Sprintf("%q AS %q", edgeAlias, edgeAlias))
		// Join source -> edge on source key.
		if edge != nil && len(edge.SourceCols) > 0 && len(edge.TargetCols) > 0 {
			wheres = append(wheres, joinClause(edgeAlias, edge.SourceCols, srcAlias, srcPKCols(pg, edge.SourceTable))...)
			wheres = append(wheres, joinClause(edgeAlias, edge.TargetCols, dstAliasResolved, srcPKCols(pg, edge.TargetTable))...)
		}
		froms = append(froms, fmt.Sprintf("%q AS %q", dstAlias, dstAliasResolved))
	} else {
		// No edge: cross join destination.
		froms = append(froms, fmt.Sprintf("%q AS %q", dstAlias, dstAliasResolved))
	}

	if whereClause != "" {
		wheres = append(wheres, rewriteVars(whereClause, map[string]string{
			srcVar: srcAlias, dstVar: dstAlias, edgeVar: edgeAlias,
		}))
	}

	q := "SELECT " + selects[0] + " FROM " + strings.Join(froms, ", ")
	if len(wheres) > 0 {
		q += " WHERE " + strings.Join(wheres, " AND ")
	}
	return q, nil
}

var (
	// Supports optional variable and label on each node, and an optional edge
	// segment: (v:L)-[e:L]->(v2:L) or ()-[]->() etc.
	patternRe = regexp.MustCompile(`^\(\s*([A-Za-z_]\w*)?(?:\s*:\s*([A-Za-z_]\w*))?\s*\)\s*-\s*\[\s*([A-Za-z_]\w*)?(?:\s*:\s*([A-Za-z_]\w*))?\s*\]\s*->\s*\(\s*([A-Za-z_]\w*)?(?:\s*:\s*([A-Za-z_]\w*))?\s*\)$`)
)

func parsePattern(pattern string) (srcVar, srcLabel, edgeVar, edgeLabel, dstVar, dstLabel string, err error) {
	m := patternRe.FindStringSubmatch(pattern)
	if m == nil {
		return "", "", "", "", "", "", fmt.Errorf("unsupported MATCH pattern %q", pattern)
	}
	return m[1], m[2], m[3], m[4], m[5], m[6], nil
}

func resolveNodeAlias(pg *PropertyGraph, label string) string {
	if label == "" {
		if len(pg.Nodes) > 0 {
			return pg.Nodes[0].Table
		}
		return ""
	}
	for _, n := range pg.Nodes {
		for _, l := range n.Labels {
			if strings.EqualFold(l, label) {
				return n.Table
			}
		}
	}
	return ""
}

func resolveEdgeAlias(pg *PropertyGraph, label string) string {
	if label == "" {
		return ""
	}
	for _, e := range pg.Edges {
		for _, l := range e.Labels {
			if strings.EqualFold(l, label) {
				return e.Table
			}
		}
	}
	return ""
}

func findEdge(pg *PropertyGraph, label string) *EdgeTable {
	for i := range pg.Edges {
		for _, l := range pg.Edges[i].Labels {
			if strings.EqualFold(l, label) {
				return &pg.Edges[i]
			}
		}
	}
	return nil
}

func srcPKCols(pg *PropertyGraph, nodeTable string) []string {
	for _, n := range pg.Nodes {
		if strings.EqualFold(n.Table, nodeTable) || strings.EqualFold(n.Alias, nodeTable) {
			if len(n.KeyCols) > 0 {
				return n.KeyCols
			}
		}
	}
	return nil
}

func joinClause(leftAlias string, leftCols []string, rightAlias string, rightCols []string) []string {
	var conds []string
	n := len(leftCols)
	if len(rightCols) < n {
		n = len(rightCols)
	}
	for i := 0; i < n; i++ {
		conds = append(conds, fmt.Sprintf("%q.%q = %q.%q", leftAlias, leftCols[i], rightAlias, rightCols[i]))
	}
	return conds
}

// rewriteVars replaces `var.col` with `alias.col` per the provided map.
func rewriteVars(s string, vars map[string]string) string {
	out := s
	for v, alias := range vars {
		if v == "" {
			continue
		}
		out = regexp.MustCompile(`(?i)\b`+regexp.QuoteMeta(v)+`\.`).ReplaceAllString(out, alias+".")
	}
	return out
}
