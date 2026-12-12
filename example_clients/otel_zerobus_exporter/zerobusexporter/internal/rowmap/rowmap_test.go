package rowmap

import (
	"encoding/json"
	"flag"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

var update = flag.Bool("update", false, "rewrite the golden files")

var (
	ts0     = pcommon.NewTimestampFromTime(time.Date(2026, 12, 8, 10, 30, 0, 0, time.UTC))
	ts1     = ts0 + 2_000_000_000
	traceID = pcommon.TraceID{0x5b, 0x8e, 0xff, 0xf7, 0x98, 0x03, 0x81, 0x03, 0xd2, 0x69, 0xb6, 0x33, 0x81, 0x3f, 0xc6, 0x0c}
	spanID  = pcommon.SpanID{0xee, 0xe1, 0x9b, 0x7e, 0xc3, 0xc1, 0xb1, 0x74}
	parent  = pcommon.SpanID{0xee, 0xe1, 0x9b, 0x7e, 0xc3, 0xc1, 0xb1, 0x73}
)

// golden compares the mapped rows and rejections with testdata/golden/<name>.json.
func golden(t *testing.T, name string, rows Rows) {
	t.Helper()
	got := map[string]any{"rejected": rows.Rejected}
	var list []any
	for _, m := range rows.Messages {
		b, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		var v any
		if err := json.Unmarshal(b, &v); err != nil {
			t.Fatal(err)
		}
		list = append(list, v)
	}
	got["rows"] = list
	if rows.Rejected == nil {
		got["rejected"] = map[string]int{}
	}
	out, err := json.MarshalIndent(got, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	out = append(out, '\n')
	path := filepath.Join("testdata", "golden", name+".json")
	if *update {
		if err := os.WriteFile(path, out, 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("%v (run go test ./internal/rowmap -update)", err)
	}
	if string(want) != string(out) {
		t.Errorf("%s: rows differ from golden file\n--- got\n%s", name, out)
	}
}

// field reads a dotted column path from a row, for direct assertions.
func field(t *testing.T, m proto.Message, path string) (protoreflect.Value, bool) {
	t.Helper()
	msg := m.ProtoReflect()
	parts := strings.Split(path, ".")
	for i, p := range parts {
		fd := msg.Descriptor().Fields().ByName(protoreflect.Name(p))
		if fd == nil {
			t.Fatalf("no column %s in %s", p, path)
		}
		if !msg.Has(fd) {
			return protoreflect.Value{}, false
		}
		v := msg.Get(fd)
		if i == len(parts)-1 {
			return v, true
		}
		msg = v.Message()
	}
	return protoreflect.Value{}, false
}

func strField(t *testing.T, m proto.Message, path string) string {
	t.Helper()
	v, ok := field(t, m, path)
	if !ok {
		t.Fatalf("%s is NULL", path)
	}
	return v.String()
}

func isNull(t *testing.T, m proto.Message, path string) bool {
	t.Helper()
	_, ok := field(t, m, path)
	return !ok
}

func newTraces() (ptrace.Traces, ptrace.Span) {
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	rs.SetSchemaUrl("https://opentelemetry.io/schemas/1.26.0")
	rs.Resource().Attributes().PutStr("service.name", "checkout")
	rs.Resource().Attributes().PutStr("host.name", "host-1")
	rs.Resource().SetDroppedAttributesCount(1)
	ss := rs.ScopeSpans().AppendEmpty()
	ss.SetSchemaUrl("https://opentelemetry.io/schemas/1.27.0")
	ss.Scope().SetName("io.opentelemetry.http")
	ss.Scope().SetVersion("1.2.3")
	ss.Scope().Attributes().PutBool("scope.attr", true)
	s := ss.Spans().AppendEmpty()
	s.SetTraceID(traceID)
	s.SetSpanID(spanID)
	s.SetParentSpanID(parent)
	s.TraceState().FromRaw("vendor=value")
	s.SetName("GET /cart")
	s.SetKind(ptrace.SpanKindServer)
	s.SetStartTimestamp(ts0)
	s.SetEndTimestamp(ts1)
	s.Status().SetCode(ptrace.StatusCodeOk)
	s.Status().SetMessage("fine")
	return td, s
}

func TestTracesBasic(t *testing.T) {
	td, s := newTraces()
	s.Attributes().PutStr("http.method", "GET")
	s.Attributes().PutInt("http.status_code", 200)
	s.SetDroppedAttributesCount(2)
	e := s.Events().AppendEmpty()
	e.SetName("exception")
	e.SetTimestamp(ts0 + 1_000_000_000)
	e.Attributes().PutStr("exception.type", "Timeout")
	s.SetDroppedEventsCount(3)
	l := s.Links().AppendEmpty()
	l.SetTraceID(traceID)
	l.SetSpanID(parent)
	l.TraceState().FromRaw("k=v")
	l.SetFlags(1)
	s.SetDroppedLinksCount(4)
	s.SetFlags(0x101)

	rows := Traces(td)
	golden(t, "traces_basic", rows)
	if len(rows.Messages) != 1 || rows.RejectedCount() != 0 {
		t.Fatalf("rows %d rejected %d", len(rows.Messages), rows.RejectedCount())
	}
	m := rows.Messages[0]
	// IDs: lowercase hex, 32 and 16 characters.
	if got := strField(t, m, "trace_id"); got != "5b8efff798038103d269b633813fc60c" {
		t.Errorf("trace_id %q", got)
	}
	if got := strField(t, m, "span_id"); len(got) != 16 {
		t.Errorf("span_id %q", got)
	}
	// Enums hold the OTLP names.
	if strField(t, m, "kind") != "SPAN_KIND_SERVER" || strField(t, m, "status.code") != "STATUS_CODE_OK" {
		t.Error("enum names")
	}
	// time is microseconds from start_time_unix_nano; date is days since the epoch.
	v, _ := field(t, m, "time")
	if v.Int() != int64(ts0)/1000 {
		t.Errorf("time %d", v.Int())
	}
	d, _ := field(t, m, "date")
	if want := time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC).Unix() / 86400; d.Int() != want {
		t.Errorf("date %d, want %d", d.Int(), want)
	}
	if strField(t, m, "service_name") != "checkout" {
		t.Error("service_name")
	}
	// Denormalization: resource and scope on every row.
	if strField(t, m, "resource.attributes") != `{"host.name":"host-1","service.name":"checkout"}` {
		t.Errorf("resource.attributes %s", strField(t, m, "resource.attributes"))
	}
	if strField(t, m, "instrumentation_scope.name") != "io.opentelemetry.http" ||
		strField(t, m, "span_schema_url") != "https://opentelemetry.io/schemas/1.27.0" {
		t.Error("scope")
	}
	// record_id stays NULL.
	if !isNull(t, m, "record_id") {
		t.Error("record_id must be NULL")
	}
}

func TestTracesInvalidParentIsNull(t *testing.T) {
	td, s := newTraces()
	s.SetParentSpanID(pcommon.SpanID{})
	rows := Traces(td)
	golden(t, "traces_root_span", rows)
	if !isNull(t, rows.Messages[0], "parent_span_id") {
		t.Error("an invalid parent_span_id must be NULL")
	}
}

func TestTracesRejected(t *testing.T) {
	td, _ := newTraces()
	spans := td.ResourceSpans().At(0).ScopeSpans().At(0).Spans()
	noTrace := spans.AppendEmpty()
	spans.At(0).CopyTo(noTrace)
	noTrace.SetTraceID(pcommon.TraceID{})
	noSpan := spans.AppendEmpty()
	spans.At(0).CopyTo(noSpan)
	noSpan.SetSpanID(pcommon.SpanID{})
	noStart := spans.AppendEmpty()
	spans.At(0).CopyTo(noStart)
	noStart.SetStartTimestamp(0)

	rows := Traces(td)
	golden(t, "traces_rejected", rows)
	want := map[string]int{ReasonInvalidTraceID: 1, ReasonInvalidSpanID: 1, ReasonMissingStartTime: 1}
	if len(rows.Messages) != 1 || !equalCounts(rows.Rejected, want) {
		t.Errorf("rows %d rejected %v", len(rows.Messages), rows.Rejected)
	}
}

func TestTracesUndefinedEnums(t *testing.T) {
	td, s := newTraces()
	s.SetKind(ptrace.SpanKind(42))
	s.Status().SetCode(ptrace.StatusCode(7))
	rows := Traces(td)
	golden(t, "traces_undefined_enums", rows)
	if strField(t, rows.Messages[0], "kind") != "42" || strField(t, rows.Messages[0], "status.code") != "7" {
		t.Error("an undefined enum value must be stored as its number")
	}
}

func TestTracesLinkIDsNotValidated(t *testing.T) {
	td, s := newTraces()
	s.Links().AppendEmpty() // all-zero IDs
	rows := Traces(td)
	golden(t, "traces_link_ids", rows)
	links, _ := field(t, rows.Messages[0], "links")
	l := links.List().Get(0).Message().Interface()
	if strField(t, l, "trace_id") != strings.Repeat("0", 32) || strField(t, l, "span_id") != strings.Repeat("0", 16) {
		t.Error("link IDs must be hex-encoded as received")
	}
}

func TestTracesUnsignedWrap(t *testing.T) {
	td, s := newTraces()
	s.SetFlags(math.MaxUint32)
	s.SetDroppedAttributesCount(math.MaxInt32 + 1)
	rows := Traces(td)
	golden(t, "traces_unsigned_wrap", rows)
	f, _ := field(t, rows.Messages[0], "flags")
	c, _ := field(t, rows.Messages[0], "dropped_attributes_count")
	if f.Int() != -1 || c.Int() != math.MinInt32 {
		t.Errorf("flags %d dropped %d: unsigned values above the signed maximum must wrap", f.Int(), c.Int())
	}
}

func TestAttributeValues(t *testing.T) {
	td, s := newTraces()
	a := s.Attributes()
	a.PutStr("str", "a \"quoted\" value")
	a.PutBool("bool", true)
	a.PutInt("int", -7)
	a.PutDouble("double", 1.5)
	a.PutDouble("nan", math.NaN())
	a.PutDouble("inf", math.Inf(1))
	a.PutDouble("neginf", math.Inf(-1))
	a.PutEmptyBytes("bytes").FromRaw([]byte{0x01, 0xff})
	arr := a.PutEmptySlice("array")
	arr.AppendEmpty().SetStr("x")
	arr.AppendEmpty().SetInt(1)
	arr.AppendEmpty().SetDouble(math.NaN())
	kv := a.PutEmptyMap("kvlist")
	kv.PutStr("inner", "v")
	kv.PutEmptyBytes("b").FromRaw([]byte{0xab})
	a.PutEmpty("empty")

	rows := Traces(td)
	golden(t, "attribute_values", rows)
	want := `{"array":["x",1,"NaN"],"bool":true,"bytes":"01ff","double":1.5,"empty":null,` +
		`"inf":"Infinity","int":-7,"kvlist":{"b":"ab","inner":"v"},"nan":"NaN","neginf":"-Infinity",` +
		`"str":"a \"quoted\" value"}`
	got := strField(t, rows.Messages[0], "attributes")
	if got != want {
		t.Errorf("attributes\n got %s\nwant %s", got, want)
	}
	var parsed map[string]any
	if err := json.Unmarshal([]byte(got), &parsed); err != nil {
		t.Errorf("attributes must be valid JSON for VARIANT: %v", err)
	}
}

// pcommon.Map's API can't hold a duplicate key, but data decoded from the wire
// can, so this case is built from OTLP JSON.
func TestDuplicateKeyLastWins(t *testing.T) {
	const otlp = `{"resourceSpans":[{"resource":{},"scopeSpans":[{"scope":{},"spans":[{
	  "traceId":"5b8efff798038103d269b633813fc60c","spanId":"eee19b7ec3c1b174",
	  "name":"dup","startTimeUnixNano":"1765189800000000000",
	  "attributes":[
	    {"key":"k","value":{"stringValue":"first"}},
	    {"key":"other","value":{"intValue":"1"}},
	    {"key":"k","value":{"stringValue":"last"}}]}]}]}]}`
	td, err := (&ptrace.JSONUnmarshaler{}).UnmarshalTraces([]byte(otlp))
	if err != nil {
		t.Fatal(err)
	}
	if td.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).Attributes().Len() != 3 {
		t.Skip("pdata deduplicated the keys on decode; nothing to test")
	}
	rows := Traces(td)
	golden(t, "duplicate_key", rows)
	if got := strField(t, rows.Messages[0], "attributes"); got != `{"k":"last","other":1}` {
		t.Errorf("attributes %s: the last value must win", got)
	}
}

func newLogs() (plog.Logs, plog.LogRecord) {
	ld := plog.NewLogs()
	rl := ld.ResourceLogs().AppendEmpty()
	rl.Resource().Attributes().PutStr("service.name", "checkout")
	sl := rl.ScopeLogs().AppendEmpty()
	sl.SetSchemaUrl("https://opentelemetry.io/schemas/1.27.0")
	sl.Scope().SetName("app.logger")
	l := sl.LogRecords().AppendEmpty()
	l.SetTimestamp(ts0)
	l.SetObservedTimestamp(ts1)
	l.SetSeverityNumber(plog.SeverityNumberInfo)
	l.SetSeverityText("INFO")
	l.Body().SetStr("cart updated")
	l.SetTraceID(traceID)
	l.SetSpanID(spanID)
	l.SetEventName("cart.update")
	l.SetFlags(plog.DefaultLogRecordFlags.WithIsSampled(true))
	l.Attributes().PutStr("user.id", "u-1")
	return ld, l
}

func TestLogsBasic(t *testing.T) {
	ld, _ := newLogs()
	rows := Logs(ld)
	golden(t, "logs_basic", rows)
	m := rows.Messages[0]
	if strField(t, m, "severity_number") != "SEVERITY_NUMBER_INFO" || strField(t, m, "body") != `"cart updated"` {
		t.Error("severity or body")
	}
	v, _ := field(t, m, "time")
	if v.Int() != int64(ts0)/1000 {
		t.Error("time must come from time_unix_nano")
	}
}

func TestLogsObservedTimeFallback(t *testing.T) {
	ld, l := newLogs()
	l.SetTimestamp(0)
	rows := Logs(ld)
	golden(t, "logs_observed_time", rows)
	v, _ := field(t, rows.Messages[0], "time")
	if v.Int() != int64(ts1)/1000 {
		t.Error("time must fall back to observed_time_unix_nano")
	}
}

func TestLogsInvalidIDsAreNull(t *testing.T) {
	ld, l := newLogs()
	l.SetTraceID(pcommon.TraceID{})
	l.SetSpanID(pcommon.SpanID{})
	l.Body().SetEmptyMap().PutEmptyBytes("payload").FromRaw([]byte{0x01, 0xff})
	l.SetSeverityNumber(plog.SeverityNumber(42))
	rows := Logs(ld)
	golden(t, "logs_invalid_ids", rows)
	if rows.RejectedCount() != 0 || len(rows.Messages) != 1 {
		t.Fatal("log records are never rejected")
	}
	m := rows.Messages[0]
	if !isNull(t, m, "trace_id") || !isNull(t, m, "span_id") {
		t.Error("invalid log IDs must be NULL")
	}
	if strField(t, m, "body") != `{"payload":"01ff"}` || strField(t, m, "severity_number") != "42" {
		t.Error("body or undefined severity")
	}
}

func TestLogsEmptyBodyIsNull(t *testing.T) {
	ld, l := newLogs()
	plog.NewLogRecord().Body().CopyTo(l.Body())
	l.SetTimestamp(0)
	l.SetObservedTimestamp(0)
	rows := Logs(ld)
	golden(t, "logs_empty", rows)
	if !isNull(t, rows.Messages[0], "body") || !isNull(t, rows.Messages[0], "time") {
		t.Error("empty body and missing times must be NULL")
	}
}

func newMetric(name string) (pmetric.Metrics, pmetric.Metric) {
	md := pmetric.NewMetrics()
	rm := md.ResourceMetrics().AppendEmpty()
	rm.Resource().Attributes().PutStr("service.name", "checkout")
	sm := rm.ScopeMetrics().AppendEmpty()
	sm.Scope().SetName("app.meter")
	m := sm.Metrics().AppendEmpty()
	m.SetName(name)
	m.SetDescription("a metric")
	m.SetUnit("1")
	m.Metadata().PutStr("meta", "data")
	return md, m
}

func TestMetricsGaugeAndSum(t *testing.T) {
	md, g := newMetric("queue.depth")
	gp := g.SetEmptyGauge().DataPoints().AppendEmpty()
	gp.SetTimestamp(ts0)
	gp.SetStartTimestamp(ts0 - 1_000_000_000)
	gp.SetDoubleValue(3.25)
	gp.Attributes().PutStr("queue", "a")
	ex := gp.Exemplars().AppendEmpty()
	ex.SetTimestamp(ts0)
	ex.SetIntValue(5)
	ex.SetTraceID(traceID)
	ex.SetSpanID(spanID)
	ex.FilteredAttributes().PutStr("f", "v")

	s := md.ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics().AppendEmpty()
	s.SetName("bytes.total")
	sum := s.SetEmptySum()
	sum.SetAggregationTemporality(pmetric.AggregationTemporalityCumulative)
	sum.SetIsMonotonic(true)
	sp := sum.DataPoints().AppendEmpty()
	sp.SetTimestamp(ts0)
	sp.SetIntValue(10_000_000_000_000_001) // as_int above 2^53 (10^16 + 1)

	rows := Metrics(md)
	golden(t, "metrics_gauge_sum", rows)
	if len(rows.Messages) != 2 {
		t.Fatalf("rows %d", len(rows.Messages))
	}
	if strField(t, rows.Messages[0], "metric_type") != "gauge" || !isNull(t, rows.Messages[0], "sum") {
		t.Error("metric_type names the one non-null struct")
	}
	if strField(t, rows.Messages[0], "metadata") != `{"meta":"data"}` {
		t.Error("metadata")
	}
	v, _ := field(t, rows.Messages[1], "sum.value")
	if v.Float() != 1e16 || v.Float() < float64(1<<53) {
		t.Errorf("as_int above 2^53 becomes a DOUBLE and loses precision: %v", v.Float())
	}
	if strField(t, rows.Messages[1], "sum.aggregation_temporality") != "CUMULATIVE" {
		t.Error("aggregation_temporality without its prefix")
	}
}

func TestMetricsHistograms(t *testing.T) {
	md, h := newMetric("latency")
	hist := h.SetEmptyHistogram()
	hist.SetAggregationTemporality(pmetric.AggregationTemporalityDelta)
	add := func(count uint64, sum float64, bounds []float64, counts []uint64) pmetric.HistogramDataPoint {
		dp := hist.DataPoints().AppendEmpty()
		dp.SetTimestamp(ts0)
		dp.SetCount(count)
		dp.SetSum(sum)
		dp.ExplicitBounds().FromRaw(bounds)
		dp.BucketCounts().FromRaw(counts)
		return dp
	}
	ok := add(3, 6, []float64{1, 5}, []uint64{1, 1, 1})
	ok.SetMin(0.5)
	ok.SetMax(4)
	add(3, 6, []float64{1, 5}, nil)               // bounds but no bucket_counts
	add(3, 6, []float64{1, 5}, []uint64{1, 2})    // wrong number of bucket_counts
	add(4, 6, []float64{1, 5}, []uint64{1, 1, 1}) // bucket_counts don't add up to count
	add(0, 2, nil, nil)                           // count 0, sum not 0
	nrv := add(9, 1, []float64{1}, []uint64{1})   // NO_RECORDED_VALUE skips the checks
	nrv.SetFlags(pmetric.DefaultDataPointFlags.WithNoRecordedValue(true))
	add(2, 3, nil, nil) // no buckets at all is valid

	e := md.ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics().AppendEmpty()
	e.SetName("latency.exp")
	eh := e.SetEmptyExponentialHistogram()
	eh.SetAggregationTemporality(pmetric.AggregationTemporalityCumulative)
	ep := eh.DataPoints().AppendEmpty()
	ep.SetTimestamp(ts0)
	ep.SetCount(6)
	ep.SetSum(10)
	ep.SetScale(2)
	ep.SetZeroCount(1)
	ep.SetZeroThreshold(0.001)
	ep.Positive().SetOffset(-1)
	ep.Positive().BucketCounts().FromRaw([]uint64{2, 2})
	ep.Negative().BucketCounts().FromRaw([]uint64{1})
	bad := eh.DataPoints().AppendEmpty()
	ep.CopyTo(bad)
	bad.SetCount(7) // positive + negative + zero_count = 6

	rows := Metrics(md)
	golden(t, "metrics_histograms", rows)
	want := map[string]int{
		ReasonBucketCountsMissing: 1, ReasonBucketCountsLength: 1,
		ReasonBucketCountsSum: 2, ReasonZeroCountNonZeroSum: 1,
	}
	if len(rows.Messages) != 4 || !equalCounts(rows.Rejected, want) {
		t.Errorf("rows %d rejected %v", len(rows.Messages), rows.Rejected)
	}
}

func TestMetricsSummary(t *testing.T) {
	md, m := newMetric("rpc.duration")
	s := m.SetEmptySummary()
	dp := s.DataPoints().AppendEmpty()
	dp.SetTimestamp(ts0)
	dp.SetCount(10)
	dp.SetSum(55)
	q := dp.QuantileValues().AppendEmpty()
	q.SetQuantile(0.99)
	q.SetValue(9.5)
	bad := s.DataPoints().AppendEmpty()
	bad.SetTimestamp(ts0)
	bad.SetSum(1) // count 0, sum not 0

	rows := Metrics(md)
	golden(t, "metrics_summary", rows)
	if len(rows.Messages) != 1 || rows.Rejected[ReasonZeroCountNonZeroSum] != 1 {
		t.Errorf("rows %d rejected %v", len(rows.Messages), rows.Rejected)
	}
}

func TestMetricsRejected(t *testing.T) {
	md, noName := newMetric("")
	noName.SetEmptyGauge().DataPoints().AppendEmpty().SetTimestamp(ts0)
	noName.Gauge().DataPoints().AppendEmpty().SetTimestamp(ts0)
	ms := md.ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics()

	badTemp := ms.AppendEmpty()
	badTemp.SetName("bad.temporality")
	bs := badTemp.SetEmptySum()
	bs.SetAggregationTemporality(pmetric.AggregationTemporality(9))
	bs.DataPoints().AppendEmpty().SetTimestamp(ts0)

	g := ms.AppendEmpty()
	g.SetName("gauge")
	gd := g.SetEmptyGauge().DataPoints()
	gd.AppendEmpty().SetDoubleValue(1) // no time_unix_nano
	gd.AppendEmpty().SetTimestamp(ts0) // no value
	nrv := gd.AppendEmpty()            // no value, NO_RECORDED_VALUE: kept, value NULL
	nrv.SetTimestamp(ts0)
	nrv.SetFlags(pmetric.DefaultDataPointFlags.WithNoRecordedValue(true))

	rows := Metrics(md)
	golden(t, "metrics_rejected", rows)
	want := map[string]int{
		ReasonMissingMetricName: 2, ReasonInvalidTemporality: 1, ReasonMissingTime: 1, ReasonMissingValue: 1,
	}
	if len(rows.Messages) != 1 || !equalCounts(rows.Rejected, want) {
		t.Fatalf("rows %d rejected %v", len(rows.Messages), rows.Rejected)
	}
	if !isNull(t, rows.Messages[0], "gauge.value") {
		t.Error("a NO_RECORDED_VALUE point has a NULL value")
	}
	if rows.FirstReason() != ReasonInvalidTemporality {
		t.Errorf("first reason %q", rows.FirstReason())
	}
}

func TestMarshal(t *testing.T) {
	td, _ := newTraces()
	recs, err := Traces(td).Marshal()
	if err != nil || len(recs) != 1 || len(recs[0]) == 0 {
		t.Fatalf("marshal: %v %d", err, len(recs))
	}
}

func equalCounts(a, b map[string]int) bool {
	if len(a) != len(b) {
		return false
	}
	keys := make([]string, 0, len(a))
	for k := range a {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if a[k] != b[k] {
			return false
		}
	}
	return true
}
