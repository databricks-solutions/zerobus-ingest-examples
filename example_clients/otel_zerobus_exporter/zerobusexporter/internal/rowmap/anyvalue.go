package rowmap // import "github.com/databricks-solutions/zerobus-ingest-examples/example_clients/otel_zerobus_exporter/zerobusexporter/internal/rowmap"

import (
	"encoding/hex"
	"encoding/json"
	"math"
	"sort"
	"strconv"
	"strings"

	"go.opentelemetry.io/collector/pdata/pcommon"
)

// attributesJSON encodes an attribute list as the JSON object a VARIANT column
// takes. Keys are sorted. If a key appears more than once, the last value wins
// (table reference, "Attribute values").
//
// An empty map returns "", which str leaves NULL, as the OTLP endpoint stores it.
func attributesJSON(m pcommon.Map) string {
	if m.Len() == 0 {
		return ""
	}
	var b strings.Builder
	writeMap(&b, m)
	return b.String()
}

// anyValueJSON encodes one AnyValue (a log body) as JSON. ok is false for an
// empty value, which is stored as NULL.
func anyValueJSON(v pcommon.Value) (string, bool) {
	if v.Type() == pcommon.ValueTypeEmpty {
		return "", false
	}
	var b strings.Builder
	writeValue(&b, v)
	return b.String(), true
}

func writeMap(b *strings.Builder, m pcommon.Map) {
	last := make(map[string]pcommon.Value, m.Len())
	keys := make([]string, 0, m.Len())
	m.Range(func(k string, v pcommon.Value) bool {
		if _, seen := last[k]; !seen {
			keys = append(keys, k)
		}
		last[k] = v
		return true
	})
	sort.Strings(keys)
	b.WriteByte('{')
	for i, k := range keys {
		if i > 0 {
			b.WriteByte(',')
		}
		writeString(b, k)
		b.WriteByte(':')
		writeValue(b, last[k])
	}
	b.WriteByte('}')
}

func writeValue(b *strings.Builder, v pcommon.Value) {
	switch v.Type() {
	case pcommon.ValueTypeStr:
		writeString(b, v.Str())
	case pcommon.ValueTypeBool:
		b.WriteString(strconv.FormatBool(v.Bool()))
	case pcommon.ValueTypeInt:
		b.WriteString(strconv.FormatInt(v.Int(), 10))
	case pcommon.ValueTypeDouble:
		writeDouble(b, v.Double())
	case pcommon.ValueTypeBytes:
		// Bytes become a lowercase hex string, for example 0x01 0xFF -> "01ff".
		writeString(b, hex.EncodeToString(v.Bytes().AsRaw()))
	case pcommon.ValueTypeSlice:
		s := v.Slice()
		b.WriteByte('[')
		for i := 0; i < s.Len(); i++ {
			if i > 0 {
				b.WriteByte(',')
			}
			writeValue(b, s.At(i))
		}
		b.WriteByte(']')
	case pcommon.ValueTypeMap:
		writeMap(b, v.Map())
	default: // empty
		b.WriteString("null")
	}
}

// writeDouble writes a double. NaN and the infinities, which JSON can't carry,
// become the strings "NaN", "Infinity", and "-Infinity".
func writeDouble(b *strings.Builder, f float64) {
	switch {
	case math.IsNaN(f):
		b.WriteString(`"NaN"`)
	case math.IsInf(f, 1):
		b.WriteString(`"Infinity"`)
	case math.IsInf(f, -1):
		b.WriteString(`"-Infinity"`)
	default:
		b.WriteString(strconv.FormatFloat(f, 'g', -1, 64))
	}
}

func writeString(b *strings.Builder, s string) {
	q, _ := json.Marshal(s) // a Go string always marshals
	b.Write(q)
}
