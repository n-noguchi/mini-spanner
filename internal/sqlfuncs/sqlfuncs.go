// Package sqlfuncs registers SQLite custom functions that implement Spanner's
// vector-search and full-text-search SQL functions. Must be called before any
// connection is opened (i.e. at process start).
package sqlfuncs

import (
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"unicode"

	"modernc.org/sqlite"
)

var registerOnce sync.Once
var registerErr error

// Register registers all custom SQLite functions. Safe to call multiple times.
func Register() error {
	registerOnce.Do(func() {
		scalar := []struct {
			name string
			nArg int32
			f    func(args []driver.Value) (driver.Value, error)
		}{
			// Vector distance functions. APPROX_* are implemented exactly the
			// same as their non-approx counterparts (brute force, no ANN index).
			{"EUCLIDEAN_DISTANCE", 2, euclideanDistance},
			{"APPROX_EUCLIDEAN_DISTANCE", 2, euclideanDistance},
			{"COSINE_DISTANCE", 2, cosineDistance},
			{"APPROX_COSINE_DISTANCE", 2, cosineDistance},
			{"DOT_PRODUCT", 2, dotProduct},
			{"APPROX_DOT_PRODUCT", 2, dotProduct},
			// Full-text search helpers.
			{"TOKENIZE_FULLTEXT", 1, tokenizeFulltext},
			{"SEARCH", 2, searchFulltext},
			{"SCORE", 2, scoreFulltext},
			{"TOKEN", 1, tokenScalar},
		}
		for _, fn := range scalar {
			f := fn.f
			// Use the deterministic variant so these functions can be used inside
			// generated columns (e.g. TOKENLIST AS (TOKENIZE_FULLTEXT(x)) STORED).
			if err := sqlite.RegisterDeterministicScalarFunction(fn.name, fn.nArg, func(ctx *sqlite.FunctionContext, args []driver.Value) (driver.Value, error) {
				return f(args)
			}); err != nil {
				registerErr = fmt.Errorf("register %s: %w", fn.name, err)
				return
			}
		}
	})
	return registerErr
}

// ---------------- vector helpers ----------------

func parseVector(v driver.Value) ([]float64, error) {
	s, ok := v.(string)
	if !ok {
		return nil, fmt.Errorf("vector: expected text JSON, got %T", v)
	}
	var out []float64
	if err := json.Unmarshal([]byte(s), &out); err == nil {
		return out, nil
	}
	// Fall back to a heterogeneous JSON array.
	var raw []interface{}
	if err := json.Unmarshal([]byte(s), &raw); err != nil {
		return nil, err
	}
	for _, x := range raw {
		out = append(out, toFloat(x))
	}
	return out, nil
}

func toFloat(v interface{}) float64 {
	switch x := v.(type) {
	case float64:
		return x
	case int64:
		return float64(x)
	case int:
		return float64(x)
	}
	return 0
}

func euclideanDistance(args []driver.Value) (driver.Value, error) {
	a, err := parseVector(args[0])
	if err != nil {
		return nil, err
	}
	b, err := parseVector(args[1])
	if err != nil {
		return nil, err
	}
	var sum float64
	for i := 0; i < len(a) && i < len(b); i++ {
		d := a[i] - b[i]
		sum += d * d
	}
	return math.Sqrt(sum), nil
}

func dotProduct(args []driver.Value) (driver.Value, error) {
	a, err := parseVector(args[0])
	if err != nil {
		return nil, err
	}
	b, err := parseVector(args[1])
	if err != nil {
		return nil, err
	}
	var sum float64
	for i := 0; i < len(a) && i < len(b); i++ {
		sum += a[i] * b[i]
	}
	return sum, nil
}

func cosineDistance(args []driver.Value) (driver.Value, error) {
	a, err := parseVector(args[0])
	if err != nil {
		return nil, err
	}
	b, err := parseVector(args[1])
	if err != nil {
		return nil, err
	}
	var dot, na, nb float64
	for i := 0; i < len(a) && i < len(b); i++ {
		dot += a[i] * b[i]
		na += a[i] * a[i]
		nb += b[i] * b[i]
	}
	if na == 0 || nb == 0 {
		return float64(1), nil
	}
	cos := dot / (math.Sqrt(na) * math.Sqrt(nb))
	// distance = 1 - cosine_similarity
	return 1 - cos, nil
}

// ---------------- full-text helpers ----------------

// tokenize splits text into lowercased word tokens.
func tokenize(s string) []string {
	s = strings.ToLower(s)
	var tokens []string
	var cur strings.Builder
	for _, r := range s {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			cur.WriteRune(r)
		} else {
			if cur.Len() > 0 {
				tokens = append(tokens, cur.String())
				cur.Reset()
			}
		}
	}
	if cur.Len() > 0 {
		tokens = append(tokens, cur.String())
	}
	return tokens
}

func tokenizeFulltext(args []driver.Value) (driver.Value, error) {
	s, ok := args[0].(string)
	if !ok {
		return nil, fmt.Errorf("TOKENIZE_FULLTEXT: expected text, got %T", args[0])
	}
	tokens := tokenize(s)
	// Deduplicate and sort for a compact tokenlist.
	sort.Strings(tokens)
	buf, err := json.Marshal(tokens)
	if err != nil {
		return nil, err
	}
	return string(buf), nil
}

func tokenScalar(args []driver.Value) (driver.Value, error) {
	s, ok := args[0].(string)
	if !ok {
		return nil, fmt.Errorf("TOKEN: expected text, got %T", args[0])
	}
	tokens := tokenize(s)
	if len(tokens) == 0 {
		return "", nil
	}
	return tokens[0], nil
}

// parseTokens decodes a stored tokenlist (JSON array of strings).
func parseTokens(v driver.Value) ([]string, error) {
	s, ok := v.(string)
	if !ok {
		return nil, fmt.Errorf("expected tokenlist text, got %T", v)
	}
	var out []string
	if err := json.Unmarshal([]byte(s), &out); err != nil {
		return nil, err
	}
	return out, nil
}

func searchFulltext(args []driver.Value) (driver.Value, error) {
	docTokens, err := parseTokens(args[0])
	if err != nil {
		return nil, err
	}
	query, ok := args[1].(string)
	if !ok {
		return nil, fmt.Errorf("SEARCH: expected query text, got %T", args[1])
	}
	docSet := make(map[string]bool, len(docTokens))
	for _, t := range docTokens {
		docSet[t] = true
	}
	for _, qt := range tokenize(query) {
		if docSet[qt] {
			return int64(1), nil
		}
	}
	return int64(0), nil
}

func scoreFulltext(args []driver.Value) (driver.Value, error) {
	docTokens, err := parseTokens(args[0])
	if err != nil {
		return nil, err
	}
	query, ok := args[1].(string)
	if !ok {
		return nil, fmt.Errorf("SCORE: expected query text, got %T", args[1])
	}
	docSet := make(map[string]bool, len(docTokens))
	for _, t := range docTokens {
		docSet[t] = true
	}
	var hits int
	for _, qt := range tokenize(query) {
		if docSet[qt] {
			hits++
		}
	}
	return float64(hits), nil
}
