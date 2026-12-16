// Package proto holds the protobuf descriptors of the three OpenTelemetry
// tables (schema version v2) that Zerobus Ingest documents. The column names
// and types follow the CREATE TABLE statements on
// https://docs.databricks.com/aws/en/ingestion/opentelemetry/configure#create-target-tables-in-unity-catalog
// and the type mapping on
// https://docs.databricks.com/aws/en/ingestion/zerobus-concepts#supported-data-types:
// TIMESTAMP is int64 microseconds, DATE is int32 days, LONG is int64, INT is
// int32, VARIANT is a JSON string, ARRAY is repeated, STRUCT is a nested message.
//
// The descriptors are built in Go so that no protoc step is needed. The
// otel_*_v2.proto files in this folder are rendered from them, and
// TestProtoFilesInSync keeps the two in step.
package proto // import "github.com/databricks-solutions/zerobus-ingest-examples/example_clients/otel_zerobus_exporter/zerobusexporter/internal/proto"

import (
	"fmt"

	gproto "google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
)

// Package is the protobuf package of the table descriptors.
const Package = "zerobusexporter.v2"

type kind int

const (
	kString kind = iota
	kInt64
	kInt32
	kDouble
	kBool
	kMessage
)

type field struct {
	name     string
	kind     kind
	repeated bool
	msg      string // nested message name, for kMessage
}

type message struct {
	name   string
	fields []field
}

func str(n string) field                  { return field{name: n, kind: kString} }
func i64(n string) field                  { return field{name: n, kind: kInt64} }
func i32(n string) field                  { return field{name: n, kind: kInt32} }
func f64(n string) field                  { return field{name: n, kind: kDouble} }
func boolean(n string) field              { return field{name: n, kind: kBool} }
func msg(n, m string) field               { return field{name: n, kind: kMessage, msg: m} }
func list(n, m string) field              { return field{name: n, kind: kMessage, msg: m, repeated: true} }
func listI64(n string) field              { return field{name: n, kind: kInt64, repeated: true} }
func listF64(n string) field              { return field{name: n, kind: kDouble, repeated: true} }
func variant(n string) field              { return str(n) } // VARIANT is sent as a JSON string
func timestamp(n string) field            { return i64(n) } // TIMESTAMP is int64 microseconds
func date(n string) field                 { return i32(n) } // DATE is int32 days since the epoch
func fields(f ...field) []field           { return f }
func nested(n string, f ...field) message { return message{name: n, fields: f} }

var resourceMsg = nested("Resource", variant("attributes"), i32("dropped_attributes_count"))

var scopeMsg = nested("InstrumentationScope",
	str("name"), str("version"), variant("attributes"), i32("dropped_attributes_count"))

var exemplarMsg = nested("Exemplar",
	i64("time_unix_nano"), f64("value"), str("span_id"), str("trace_id"), variant("filtered_attributes"))

type table struct {
	file   string
	row    message
	nested []message
}

var spans = table{
	file: "otel_spans_v2.proto",
	row: message{name: "SpanRow", fields: fields(
		str("record_id"), timestamp("time"), date("date"), str("service_name"),
		str("trace_id"), str("span_id"), str("trace_state"), str("parent_span_id"),
		i32("flags"), str("name"), str("kind"),
		i64("start_time_unix_nano"), i64("end_time_unix_nano"),
		variant("attributes"), i32("dropped_attributes_count"),
		list("events", "Event"), i32("dropped_events_count"),
		list("links", "Link"), i32("dropped_links_count"),
		msg("status", "Status"),
		msg("resource", "Resource"), str("resource_schema_url"),
		msg("instrumentation_scope", "InstrumentationScope"), str("span_schema_url"),
	)},
	nested: []message{
		nested("Event", i64("time_unix_nano"), str("name"), variant("attributes"), i32("dropped_attributes_count")),
		nested("Link", str("trace_id"), str("span_id"), str("trace_state"), variant("attributes"),
			i32("dropped_attributes_count"), i32("flags")),
		nested("Status", str("message"), str("code")),
		resourceMsg, scopeMsg,
	},
}

var logs = table{
	file: "otel_logs_v2.proto",
	row: message{name: "LogRow", fields: fields(
		str("record_id"), timestamp("time"), date("date"), str("service_name"),
		str("event_name"), str("trace_id"), str("span_id"),
		i64("time_unix_nano"), i64("observed_time_unix_nano"),
		str("severity_number"), str("severity_text"),
		variant("body"), variant("attributes"), i32("dropped_attributes_count"), i32("flags"),
		msg("resource", "Resource"), str("resource_schema_url"),
		msg("instrumentation_scope", "InstrumentationScope"), str("log_schema_url"),
	)},
	nested: []message{resourceMsg, scopeMsg},
}

var metrics = table{
	file: "otel_metrics_v2.proto",
	row: message{name: "MetricRow", fields: fields(
		str("record_id"), timestamp("time"), date("date"), str("service_name"),
		i64("start_time_unix_nano"), i64("time_unix_nano"),
		str("name"), str("description"), str("unit"), str("metric_type"),
		msg("gauge", "Gauge"), msg("sum", "Sum"), msg("histogram", "Histogram"),
		msg("exponential_histogram", "ExponentialHistogram"), msg("summary", "Summary"),
		variant("metadata"),
		msg("resource", "Resource"), str("resource_schema_url"),
		msg("instrumentation_scope", "InstrumentationScope"), str("metric_schema_url"),
	)},
	nested: []message{
		exemplarMsg,
		nested("Gauge", f64("value"), list("exemplars", "Exemplar"), variant("attributes"), i32("flags")),
		nested("Sum", f64("value"), list("exemplars", "Exemplar"), variant("attributes"), i32("flags"),
			str("aggregation_temporality"), boolean("is_monotonic")),
		nested("Histogram", i64("count"), f64("sum"), listI64("bucket_counts"), listF64("explicit_bounds"),
			list("exemplars", "Exemplar"), variant("attributes"), i32("flags"), f64("min"), f64("max"),
			str("aggregation_temporality")),
		nested("Buckets", i32("offset"), listI64("bucket_counts")),
		nested("ExponentialHistogram", variant("attributes"), i64("count"), f64("sum"), i32("scale"),
			i64("zero_count"), msg("positive_bucket", "Buckets"), msg("negative_bucket", "Buckets"),
			i32("flags"), list("exemplars", "Exemplar"), f64("min"), f64("max"), f64("zero_threshold"),
			str("aggregation_temporality")),
		nested("ValueAtQuantile", f64("quantile"), f64("value")),
		nested("Summary", i64("count"), f64("sum"), list("quantile_values", "ValueAtQuantile"),
			variant("attributes"), i32("flags")),
		resourceMsg, scopeMsg,
	},
}

func (t table) fileDescriptorProto() *descriptorpb.FileDescriptorProto {
	row := t.row.descriptorProto(t.row.name)
	for _, n := range t.nested {
		row.NestedType = append(row.NestedType, n.descriptorProto(t.row.name))
	}
	return &descriptorpb.FileDescriptorProto{
		Name:        gproto.String(t.file),
		Package:     gproto.String(Package),
		Syntax:      gproto.String("proto2"),
		MessageType: []*descriptorpb.DescriptorProto{row},
	}
}

func (m message) descriptorProto(row string) *descriptorpb.DescriptorProto {
	d := &descriptorpb.DescriptorProto{Name: gproto.String(m.name)}
	for i, f := range m.fields {
		fd := &descriptorpb.FieldDescriptorProto{
			Name:   gproto.String(f.name),
			Number: gproto.Int32(int32(i + 1)),
			Label:  descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
		}
		if f.repeated {
			fd.Label = descriptorpb.FieldDescriptorProto_LABEL_REPEATED.Enum()
		}
		switch f.kind {
		case kString:
			fd.Type = descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum()
		case kInt64:
			fd.Type = descriptorpb.FieldDescriptorProto_TYPE_INT64.Enum()
		case kInt32:
			fd.Type = descriptorpb.FieldDescriptorProto_TYPE_INT32.Enum()
		case kDouble:
			fd.Type = descriptorpb.FieldDescriptorProto_TYPE_DOUBLE.Enum()
		case kBool:
			fd.Type = descriptorpb.FieldDescriptorProto_TYPE_BOOL.Enum()
		case kMessage:
			fd.Type = descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum()
			fd.TypeName = gproto.String(fmt.Sprintf(".%s.%s.%s", Package, row, f.msg))
		}
		d.Field = append(d.Field, fd)
	}
	return d
}

// Table is one OpenTelemetry table: its row message descriptor and the
// serialized DescriptorProto that a Zerobus stream is opened with.
type Table struct {
	File       protoreflect.FileDescriptor
	Row        protoreflect.MessageDescriptor
	Descriptor []byte
}

func build(t table) Table {
	fd, err := protodesc.NewFile(t.fileDescriptorProto(), nil)
	if err != nil {
		panic(fmt.Sprintf("zerobusexporter: invalid descriptor %s: %v", t.file, err))
	}
	row := fd.Messages().ByName(protoreflect.Name(t.row.name))
	b, err := gproto.Marshal(protodesc.ToDescriptorProto(row))
	if err != nil {
		panic(fmt.Sprintf("zerobusexporter: marshal descriptor %s: %v", t.file, err))
	}
	return Table{File: fd, Row: row, Descriptor: b}
}

var (
	// Spans is the <prefix>_otel_spans table.
	Spans = build(spans)
	// Logs is the <prefix>_otel_logs table.
	Logs = build(logs)
	// Metrics is the <prefix>_otel_metrics table.
	Metrics = build(metrics)
)
