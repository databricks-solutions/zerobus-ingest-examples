// Package rowmap converts pdata into rows of the three OpenTelemetry tables
// that Zerobus Ingest documents, following the table reference:
// https://docs.databricks.com/aws/en/ingestion/opentelemetry/table-reference
//
// One span, log record, or metric data point becomes one row. Records that the
// table reference lists under "Rejected records" are not mapped; they are
// counted by reason in Rows.Rejected.
package rowmap // import "github.com/databricks-solutions/zerobus-ingest-examples/example_clients/otel_zerobus_exporter/zerobusexporter/internal/rowmap"

import (
	"fmt"
	"sort"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"
)

// Rows is the result of mapping one pdata batch.
type Rows struct {
	Messages []proto.Message
	// Rejected counts the records that were not mapped, by reason.
	Rejected map[string]int
}

// RejectedCount is the number of rejected records.
func (r Rows) RejectedCount() int {
	n := 0
	for _, c := range r.Rejected {
		n += c
	}
	return n
}

// FirstReason is the alphabetically first rejection reason, for log messages.
func (r Rows) FirstReason() string {
	reasons := make([]string, 0, len(r.Rejected))
	for k := range r.Rejected {
		reasons = append(reasons, k)
	}
	sort.Strings(reasons)
	if len(reasons) == 0 {
		return ""
	}
	return reasons[0]
}

// Marshal encodes every row as a protobuf record.
func (r Rows) Marshal() ([][]byte, error) {
	out := make([][]byte, 0, len(r.Messages))
	for _, m := range r.Messages {
		b, err := proto.Marshal(m)
		if err != nil {
			return nil, fmt.Errorf("marshal row: %w", err)
		}
		out = append(out, b)
	}
	return out, nil
}

func (r *Rows) reject(reason string, n int) {
	if n <= 0 {
		return
	}
	if r.Rejected == nil {
		r.Rejected = map[string]int{}
	}
	r.Rejected[reason] += n
}

// row wraps a dynamic message and sets fields by column name.
type row struct{ m protoreflect.Message }

func newRow(md protoreflect.MessageDescriptor) row { return row{dynamicpb.NewMessage(md)} }

func (r row) fd(name string) protoreflect.FieldDescriptor {
	fd := r.m.Descriptor().Fields().ByName(protoreflect.Name(name))
	if fd == nil {
		panic(fmt.Sprintf("rowmap: %s has no column %q", r.m.Descriptor().FullName(), name))
	}
	return fd
}

// str sets a STRING or VARIANT column. An empty string is left NULL, as the
// OTLP endpoint stores it.
func (r row) str(name, v string) {
	if v != "" {
		r.m.Set(r.fd(name), protoreflect.ValueOfString(v))
	}
}
func (r row) i64(name string, v int64) { r.m.Set(r.fd(name), protoreflect.ValueOfInt64(v)) }
func (r row) i32(name string, v int32) { r.m.Set(r.fd(name), protoreflect.ValueOfInt32(v)) }
func (r row) f64(name string, v float64) {
	r.m.Set(r.fd(name), protoreflect.ValueOfFloat64(v))
}
func (r row) boolean(name string, v bool) { r.m.Set(r.fd(name), protoreflect.ValueOfBool(v)) }

// u32 stores an unsigned 32-bit OTLP field in a signed INT column. Values above
// the signed maximum wrap, as the table reference documents.
func (r row) u32(name string, v uint32) { r.i32(name, int32(v)) } //nolint:gosec // documented wrap

// u64 stores an unsigned 64-bit OTLP field in a signed LONG column (wraps).
func (r row) u64(name string, v uint64) { r.i64(name, int64(v)) } //nolint:gosec // documented wrap

func (r row) sub(name string) row { return row{r.m.Mutable(r.fd(name)).Message()} }

func (r row) add(name string) row {
	l := r.m.Mutable(r.fd(name)).List()
	v := l.NewElement()
	l.Append(v)
	return row{v.Message()}
}

func (r row) addI64(name string, v int64) {
	r.m.Mutable(r.fd(name)).List().Append(protoreflect.ValueOfInt64(v))
}

func (r row) addF64(name string, v float64) {
	r.m.Mutable(r.fd(name)).List().Append(protoreflect.ValueOfFloat64(v))
}

// header sets the derived columns shared by all three tables: time, date, and
// service_name, and the denormalized resource and instrumentation scope.
type header struct {
	resource       pcommon.Resource
	resourceSchema string
	scope          pcommon.InstrumentationScope
	scopeSchema    string
	scopeSchemaCol string // span_schema_url, log_schema_url or metric_schema_url
}

func (h header) apply(r row) {
	res := r.sub("resource")
	res.str("attributes", attributesJSON(h.resource.Attributes()))
	res.u32("dropped_attributes_count", h.resource.DroppedAttributesCount())
	r.str("resource_schema_url", h.resourceSchema)

	sc := r.sub("instrumentation_scope")
	sc.str("name", h.scope.Name())
	sc.str("version", h.scope.Version())
	sc.str("attributes", attributesJSON(h.scope.Attributes()))
	sc.u32("dropped_attributes_count", h.scope.DroppedAttributesCount())
	r.str(h.scopeSchemaCol, h.scopeSchema)

	if v, ok := h.resource.Attributes().Get("service.name"); ok {
		r.str("service_name", v.AsString())
	}
}

const (
	microsPerDay = int64(86_400_000_000)
)

// setTime sets time (microseconds from the Unix epoch) and date (days since
// the epoch) from a nanosecond timestamp.
func setTime(r row, nanos uint64) {
	micros := int64(nanos / 1000) //nolint:gosec // nanos/1000 always fits in int64
	r.i64("time", micros)
	r.i32("date", int32(micros/microsPerDay)) //nolint:gosec // days since 1970 fit in int32
}
