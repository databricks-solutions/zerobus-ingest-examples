package rowmap // import "github.com/databricks-solutions/zerobus-ingest-examples/example_clients/otel_zerobus_exporter/zerobusexporter/internal/rowmap"

import (
	"go.opentelemetry.io/collector/pdata/plog"

	pb "github.com/databricks-solutions/zerobus-ingest-examples/example_clients/otel_zerobus_exporter/zerobusexporter/internal/proto"
)

// Logs maps every log record to a row of the logs table. Log records are never
// rejected for their content (table reference, "Rejected records").
// record_id is left NULL.
func Logs(ld plog.Logs) Rows {
	var out Rows
	rls := ld.ResourceLogs()
	for i := 0; i < rls.Len(); i++ {
		rl := rls.At(i)
		sls := rl.ScopeLogs()
		for j := 0; j < sls.Len(); j++ {
			sl := sls.At(j)
			h := header{
				resource: rl.Resource(), resourceSchema: rl.SchemaUrl(),
				scope: sl.Scope(), scopeSchema: sl.SchemaUrl(), scopeSchemaCol: "log_schema_url",
			}
			lrs := sl.LogRecords()
			for k := 0; k < lrs.Len(); k++ {
				out.Messages = append(out.Messages, logRow(h, lrs.At(k)).m.Interface())
			}
		}
	}
	return out
}

func logRow(h header, l plog.LogRecord) row {
	r := newRow(pb.Logs.Row)
	// time comes from time_unix_nano, or observed_time_unix_nano when
	// time_unix_nano is missing. With neither, time and date stay NULL.
	switch {
	case l.Timestamp() != 0:
		setTime(r, uint64(l.Timestamp()))
	case l.ObservedTimestamp() != 0:
		setTime(r, uint64(l.ObservedTimestamp()))
	}
	h.apply(r)
	r.str("event_name", l.EventName())
	// A missing or invalid trace_id or span_id on a log record is NULL.
	if tid, ok := traceIDHex(l.TraceID()); ok {
		r.str("trace_id", tid)
	}
	if sid, ok := spanIDHex(l.SpanID()); ok {
		r.str("span_id", sid)
	}
	r.u64("time_unix_nano", uint64(l.Timestamp()))
	if l.ObservedTimestamp() != 0 {
		r.u64("observed_time_unix_nano", uint64(l.ObservedTimestamp()))
	}
	r.str("severity_number", enumName(severityNames, int32(l.SeverityNumber())))
	r.str("severity_text", l.SeverityText())
	if body, ok := anyValueJSON(l.Body()); ok {
		r.str("body", body)
	}
	r.str("attributes", attributesJSON(l.Attributes()))
	r.u32("dropped_attributes_count", l.DroppedAttributesCount())
	r.u32("flags", uint32(l.Flags()))
	return r
}
