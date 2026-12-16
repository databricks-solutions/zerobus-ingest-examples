package proto

import (
	"flag"
	"os"
	"path/filepath"
	"testing"

	gproto "google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
)

var update = flag.Bool("update", false, "rewrite the .proto files from the descriptors")

func TestProtoFilesInSync(t *testing.T) {
	for _, tbl := range []Table{Spans, Logs, Metrics} {
		name := tbl.File.Path()
		got := Render(tbl)
		if *update {
			if err := os.WriteFile(filepath.Join(".", name), []byte(got), 0o644); err != nil {
				t.Fatal(err)
			}
			continue
		}
		want, err := os.ReadFile(filepath.Join(".", name))
		if err != nil {
			t.Fatalf("%s: %v (run go test ./internal/proto -update)", name, err)
		}
		if string(want) != got {
			t.Errorf("%s is out of date: run go test ./internal/proto -update", name)
		}
	}
}

// The documented column order of each table, from the CREATE TABLE statements.
var documentedColumns = map[string][]string{
	"SpanRow": {"record_id", "time", "date", "service_name", "trace_id", "span_id", "trace_state",
		"parent_span_id", "flags", "name", "kind", "start_time_unix_nano", "end_time_unix_nano",
		"attributes", "dropped_attributes_count", "events", "dropped_events_count", "links",
		"dropped_links_count", "status", "resource", "resource_schema_url", "instrumentation_scope",
		"span_schema_url"},
	"LogRow": {"record_id", "time", "date", "service_name", "event_name", "trace_id", "span_id",
		"time_unix_nano", "observed_time_unix_nano", "severity_number", "severity_text", "body",
		"attributes", "dropped_attributes_count", "flags", "resource", "resource_schema_url",
		"instrumentation_scope", "log_schema_url"},
	"MetricRow": {"record_id", "time", "date", "service_name", "start_time_unix_nano", "time_unix_nano",
		"name", "description", "unit", "metric_type", "gauge", "sum", "histogram",
		"exponential_histogram", "summary", "metadata", "resource", "resource_schema_url",
		"instrumentation_scope", "metric_schema_url"},
}

func TestColumnsMatchDDL(t *testing.T) {
	for _, tbl := range []Table{Spans, Logs, Metrics} {
		want := documentedColumns[string(tbl.Row.Name())]
		fs := tbl.Row.Fields()
		if fs.Len() != len(want) {
			t.Fatalf("%s: %d fields, want %d", tbl.Row.Name(), fs.Len(), len(want))
		}
		for i, col := range want {
			if got := string(fs.Get(i).Name()); got != col {
				t.Errorf("%s field %d = %s, want %s", tbl.Row.Name(), i+1, got, col)
			}
		}
	}
}

func TestTypes(t *testing.T) {
	cases := map[string]protoreflect.Kind{
		"time": protoreflect.Int64Kind, "date": protoreflect.Int32Kind, "flags": protoreflect.Int32Kind,
		"attributes": protoreflect.StringKind, "start_time_unix_nano": protoreflect.Int64Kind,
	}
	for name, kind := range cases {
		if got := Spans.Row.Fields().ByName(protoreflect.Name(name)).Kind(); got != kind {
			t.Errorf("spans.%s kind %v, want %v", name, got, kind)
		}
	}
	hist := Metrics.Row.Fields().ByName("histogram").Message()
	if hist.Fields().ByName("bucket_counts").Cardinality() != protoreflect.Repeated {
		t.Error("histogram.bucket_counts must be repeated")
	}
}

// The stream descriptor is a single DescriptorProto that carries every nested
// type, so it can be resolved on its own.
func TestStreamDescriptorSelfContained(t *testing.T) {
	for _, tbl := range []Table{Spans, Logs, Metrics} {
		var d descriptorpb.DescriptorProto
		if err := gproto.Unmarshal(tbl.Descriptor, &d); err != nil {
			t.Fatal(err)
		}
		fdp := &descriptorpb.FileDescriptorProto{
			Name: gproto.String("check.proto"), Package: gproto.String(Package),
			Syntax: gproto.String("proto2"), MessageType: []*descriptorpb.DescriptorProto{&d},
		}
		if _, err := protodesc.NewFile(fdp, nil); err != nil {
			t.Errorf("%s: %v", tbl.Row.Name(), err)
		}
	}
}
