package engine

import (
	"mini-spanner/internal/graph"
	"mini-spanner/internal/store"
)

// rewriteGraphTable translates a GRAPH_TABLE(...) sub-query into a SQL JOIN,
// using the property-graph definitions stored in the schema. If the query does
// not use GRAPH_TABLE, or no matching property graph is found, it is returned
// unchanged.
func rewriteGraphTable(q string, d *store.Database) string {
	schema := d.Schema()
	if schema == nil || len(schema.PropertyGraphs) == 0 {
		return q
	}
	for _, pg := range schema.PropertyGraphs {
		if translated, ok, err := graph.TranslateGraphQuery(q, pg); ok && err == nil {
			return translated
		}
	}
	return q
}
