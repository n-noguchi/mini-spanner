package engine

import (
	"regexp"
	"strings"

	"mini-spanner/internal/store"
)

// changeStreamTVFRe matches `READ_<name>( ... )` table-valued functions used to
// read Spanner change streams.
var changeStreamTVFRe = regexp.MustCompile(`(?i)\bREAD_([A-Za-z_][A-Za-z0-9_]*)\s*\(([^)]*)\)`)

// rewriteChangeStreamTVF rewrites a change-stream read query
// `SELECT ... FROM READ_<name>(...)` into a SELECT against the internal
// change-record table for that stream.
func rewriteChangeStreamTVF(q string) string {
	if !strings.Contains(strings.ToUpper(q), "READ_") {
		return q
	}
	if !changeStreamTVFRe.MatchString(q) {
		return q
	}
	return changeStreamTVFRe.ReplaceAllStringFunc(q, func(match string) string {
		sub := changeStreamTVFRe.FindStringSubmatch(match)
		return store.ChangeRecordTable(sub[1])
	})
}
