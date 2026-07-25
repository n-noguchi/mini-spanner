// Package spannertype handles conversion between Spanner proto Type/Value
// representations and SQLite storage values (driver.Value).
package spannertype

import (
	"database/sql/driver"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"cloud.google.com/go/spanner/apiv1/spannerpb"
	structpb "google.golang.org/protobuf/types/known/structpb"
)

// SQLiteType returns the SQLite column affinity for a Spanner Type.
func SQLiteType(t *spannerpb.Type) string {
	switch t.Code {
	case spannerpb.TypeCode_BOOL:
		return "INTEGER"
	case spannerpb.TypeCode_INT64:
		return "INTEGER"
	case spannerpb.TypeCode_FLOAT64, spannerpb.TypeCode_FLOAT32:
		return "REAL"
	case spannerpb.TypeCode_STRING, spannerpb.TypeCode_TIMESTAMP, spannerpb.TypeCode_DATE,
		spannerpb.TypeCode_NUMERIC, spannerpb.TypeCode_JSON:
		return "TEXT"
	case spannerpb.TypeCode_BYTES:
		return "BLOB"
	case spannerpb.TypeCode_ARRAY:
		// Arrays stored as JSON-encoded TEXT.
		return "TEXT"
	default:
		return "TEXT"
	}
}

// EncodeValue converts a Spanner structpb.Value into a driver.Value for SQLite.
func EncodeValue(v *structpb.Value, t *spannerpb.Type) (driver.Value, error) {
	if v == nil {
		return nil, nil
	}
	switch k := v.Kind.(type) {
	case *structpb.Value_NullValue:
		return nil, nil
	case *structpb.Value_BoolValue:
		return k.BoolValue, nil
	case *structpb.Value_NumberValue:
		return k.NumberValue, nil
	case *structpb.Value_StringValue:
		if t.Code == spannerpb.TypeCode_BYTES {
			out, err := base64.StdEncoding.DecodeString(k.StringValue)
			if err != nil {
				return nil, fmt.Errorf("decode bytes: %w", err)
			}
			return out, nil
		}
		return k.StringValue, nil
	case *structpb.Value_ListValue:
		// ARRAY: encode each element and JSON-marshal.
		arr := make([]any, 0, len(k.ListValue.Values))
		if t.ArrayElementType == nil {
			return nil, fmt.Errorf("array type missing element type")
		}
		for _, ev := range k.ListValue.Values {
			evv, err := EncodeValue(ev, t.ArrayElementType)
			if err != nil {
				return nil, err
			}
			arr = append(arr, evv)
		}
		buf, err := json.Marshal(arr)
		if err != nil {
			return nil, err
		}
		return string(buf), nil
	case *structpb.Value_StructValue:
		buf, err := json.Marshal(v)
		if err != nil {
			return nil, err
		}
		return string(buf), nil
	default:
		return nil, fmt.Errorf("unsupported value kind %T", v.Kind)
	}
}

// DecodeValue converts a SQLite driver.Value into a Spanner structpb.Value
// according to the declared Spanner Type.
func DecodeValue(val driver.Value, t *spannerpb.Type) (*structpb.Value, error) {
	if val == nil {
		return &structpb.Value{Kind: &structpb.Value_NullValue{}}, nil
	}
	switch t.Code {
	case spannerpb.TypeCode_BOOL:
		b, ok := val.(bool)
		if !ok {
			if iv, ok2 := val.(int64); ok2 {
				b = iv != 0
			} else {
				return nil, fmt.Errorf("bool: unexpected %T", val)
			}
		}
		return &structpb.Value{Kind: &structpb.Value_BoolValue{BoolValue: b}}, nil
	case spannerpb.TypeCode_INT64:
		var i int64
		switch x := val.(type) {
		case int64:
			i = x
		case int:
			i = int64(x)
		case string:
			n, err := strconv.ParseInt(x, 10, 64)
			if err != nil {
				return nil, err
			}
			i = n
		default:
			return nil, fmt.Errorf("int64: unexpected %T", val)
		}
		return &structpb.Value{Kind: &structpb.Value_StringValue{StringValue: strconv.FormatInt(i, 10)}}, nil
	case spannerpb.TypeCode_FLOAT64, spannerpb.TypeCode_FLOAT32:
		f, ok := val.(float64)
		if !ok {
			if iv, ok2 := val.(int64); ok2 {
				f = float64(iv)
			} else {
				return nil, fmt.Errorf("float: unexpected %T", val)
			}
		}
		return &structpb.Value{Kind: &structpb.Value_NumberValue{NumberValue: f}}, nil
	case spannerpb.TypeCode_STRING, spannerpb.TypeCode_TIMESTAMP, spannerpb.TypeCode_DATE,
		spannerpb.TypeCode_NUMERIC, spannerpb.TypeCode_JSON:
		s, ok := val.(string)
		if !ok {
			return nil, fmt.Errorf("string: unexpected %T", val)
		}
		return &structpb.Value{Kind: &structpb.Value_StringValue{StringValue: s}}, nil
	case spannerpb.TypeCode_BYTES:
		var b []byte
		switch x := val.(type) {
		case []byte:
			b = x
		case string:
			// modernc/sqlite may return BLOB columns as string.
			b = []byte(x)
		default:
			return nil, fmt.Errorf("bytes: unexpected %T", val)
		}
		return &structpb.Value{Kind: &structpb.Value_StringValue{StringValue: base64.StdEncoding.EncodeToString(b)}}, nil
	case spannerpb.TypeCode_ARRAY:
		s, ok := val.(string)
		if !ok {
			return nil, fmt.Errorf("array: unexpected %T", val)
		}
		var raw []json.RawMessage
		if err := json.Unmarshal([]byte(s), &raw); err != nil {
			return nil, err
		}
		list := &structpb.ListValue{Values: make([]*structpb.Value, 0, len(raw))}
		for _, r := range raw {
			ev, err := decodeJSONToValue(r, t.ArrayElementType)
			if err != nil {
				return nil, err
			}
			list.Values = append(list.Values, ev)
		}
		return &structpb.Value{Kind: &structpb.Value_ListValue{ListValue: list}}, nil
	default:
		return nil, fmt.Errorf("unsupported type code %v", t.Code)
	}
}

// decodeJSONToValue decodes a raw JSON element into a Spanner value for the
// given element type (used when decoding ARRAY storage).
func decodeJSONToValue(r json.RawMessage, t *spannerpb.Type) (*structpb.Value, error) {
	s := strings.TrimSpace(string(r))
	if s == "null" {
		return &structpb.Value{Kind: &structpb.Value_NullValue{}}, nil
	}
	var dv driver.Value
	switch t.Code {
	case spannerpb.TypeCode_BOOL:
		var b bool
		if err := json.Unmarshal(r, &b); err != nil {
			return nil, err
		}
		dv = b
	case spannerpb.TypeCode_INT64:
		var n int64
		if err := json.Unmarshal(r, &n); err != nil {
			// Could be stored as string.
			var str string
			if err2 := json.Unmarshal(r, &str); err2 == nil {
				parsed, err3 := strconv.ParseInt(str, 10, 64)
				if err3 != nil {
					return nil, err3
				}
				n = parsed
			} else {
				return nil, err
			}
		}
		dv = n
	case spannerpb.TypeCode_FLOAT64, spannerpb.TypeCode_FLOAT32:
		var f float64
		if err := json.Unmarshal(r, &f); err != nil {
			return nil, err
		}
		dv = f
	case spannerpb.TypeCode_BYTES:
		var b []byte
		if err := json.Unmarshal(r, &b); err != nil {
			return nil, err
		}
		dv = b
	default:
		var str string
		if err := json.Unmarshal(r, &str); err != nil {
			return nil, err
		}
		dv = str
	}
	return DecodeValue(dv, t)
}

// CommitTimestamp is the special placeholder value indicating that a
// commit-timestamp column should be filled at commit time.
const CommitTimestamp = "spanner.commit_ts"

// IsCommitTimestampRequest returns true if a string value represents the
// commit timestamp placeholder.
func IsCommitTimestampRequest(s string) bool {
	return strings.HasPrefix(s, "spanner.commit_ts")
}

// FormatTimestamp formats a time.Time as a Spanner timestamp string.
func FormatTimestamp(t time.Time) string {
	return t.UTC().Format("2006-01-02T15:04:05.999999999Z")
}

// TypeFromCode returns a fresh spannerpb.Type for a scalar code.
func TypeFromCode(code spannerpb.TypeCode) *spannerpb.Type {
	return &spannerpb.Type{Code: code}
}
