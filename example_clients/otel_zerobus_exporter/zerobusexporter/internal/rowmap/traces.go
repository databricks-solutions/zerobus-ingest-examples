package rowmap // import "github.com/databricks-solutions/zerobus-ingest-examples/example_clients/otel_zerobus_exporter/zerobusexporter/internal/rowmap"

import (
	"go.opentelemetry.io/collector/pdata/ptrace"

	pb "github.com/databricks-solutions/zerobus-ingest-examples/example_clients/otel_zerobus_exporter/zerobusexporter/internal/proto"
)

// Rejection reasons for spans (table reference, "Rejected records").
const (
	ReasonInvalidTraceID   = "invalid_trace_id"
	ReasonInvalidSpanID    = "invalid_span_id"
	ReasonMissingStartTime = "missing_start_time"
)

// Traces maps every span to a row of the spans table. record_id is left NULL.
func Traces(td ptrace.Traces) Rows {
	var out Rows
	rss := td.ResourceSpans()
	for i := 0; i < rss.Len(); i++ {
		rs := rss.At(i)
		sss := rs.ScopeSpans()
		for j := 0; j < sss.Len(); j++ {
			ss := sss.At(j)
			h := header{
				resource: rs.Resource(), resourceSchema: rs.SchemaUrl(),
				scope: ss.Scope(), scopeSchema: ss.SchemaUrl(), scopeSchemaCol: "span_schema_url",
			}
			spans := ss.Spans()
			for k := 0; k < spans.Len(); k++ {
				if r, reason := spanRow(h, spans.At(k)); reason != "" {
					out.reject(reason, 1)
				} else {
					out.Messages = append(out.Messages, r.m.Interface())
				}
			}
		}
	}
	return out
}

func spanRow(h header, s ptrace.Span) (row, string) {
	traceID, ok := traceIDHex(s.TraceID())
	if !ok {
		return row{}, ReasonInvalidTraceID
	}
	spanID, ok := spanIDHex(s.SpanID())
	if !ok {
		return row{}, ReasonInvalidSpanID
	}
	if s.StartTimestamp() == 0 {
		return row{}, ReasonMissingStartTime
	}

	r := newRow(pb.Spans.Row)
	setTime(r, uint64(s.StartTimestamp()))
	h.apply(r)
	r.str("trace_id", traceID)
	r.str("span_id", spanID)
	r.str("trace_state", s.TraceState().AsRaw())
	// A missing or invalid parent_span_id is NULL, so the span is a root span.
	if parent, ok := spanIDHex(s.ParentSpanID()); ok {
		r.str("parent_span_id", parent)
	}
	r.u32("flags", s.Flags())
	r.str("name", s.Name())
	r.str("kind", enumName(spanKindNames, int32(s.Kind())))
	r.u64("start_time_unix_nano", uint64(s.StartTimestamp()))
	r.u64("end_time_unix_nano", uint64(s.EndTimestamp()))
	r.str("attributes", attributesJSON(s.Attributes()))
	r.u32("dropped_attributes_count", s.DroppedAttributesCount())

	events := s.Events()
	for i := 0; i < events.Len(); i++ {
		e := events.At(i)
		er := r.add("events")
		er.u64("time_unix_nano", uint64(e.Timestamp()))
		er.str("name", e.Name())
		er.str("attributes", attributesJSON(e.Attributes()))
		er.u32("dropped_attributes_count", e.DroppedAttributesCount())
	}
	r.u32("dropped_events_count", s.DroppedEventsCount())

	links := s.Links()
	for i := 0; i < links.Len(); i++ {
		l := links.At(i)
		lr := r.add("links")
		// Link IDs are stored hex-encoded as received, without validation.
		tid, _ := traceIDHex(l.TraceID())
		sid, _ := spanIDHex(l.SpanID())
		lr.str("trace_id", tid)
		lr.str("span_id", sid)
		lr.str("trace_state", l.TraceState().AsRaw())
		lr.str("attributes", attributesJSON(l.Attributes()))
		lr.u32("dropped_attributes_count", l.DroppedAttributesCount())
		lr.u32("flags", l.Flags())
	}
	r.u32("dropped_links_count", s.DroppedLinksCount())

	st := r.sub("status")
	st.str("message", s.Status().Message())
	if s.Status().Code() != ptrace.StatusCodeUnset {
		st.str("code", enumName(statusCodeNames, int32(s.Status().Code())))
	}
	return r, ""
}
