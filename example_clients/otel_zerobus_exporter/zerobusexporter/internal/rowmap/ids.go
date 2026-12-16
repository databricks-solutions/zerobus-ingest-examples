package rowmap // import "github.com/databricks-solutions/zerobus-ingest-examples/example_clients/otel_zerobus_exporter/zerobusexporter/internal/rowmap"

import (
	"encoding/hex"
	"strconv"

	"go.opentelemetry.io/collector/pdata/pcommon"
)

// IDs are lowercase hex: 32 characters for a trace ID, 16 for a span ID. An ID
// is invalid if it is all zeros (pdata IDs always have the right length, and a
// missing ID decodes as all zeros). Table reference, "ID encoding".

func traceIDHex(id pcommon.TraceID) (string, bool) {
	return hex.EncodeToString(id[:]), !id.IsEmpty()
}

func spanIDHex(id pcommon.SpanID) (string, bool) {
	return hex.EncodeToString(id[:]), !id.IsEmpty()
}

// enumName returns the OTLP name of a defined enum value, or the number of an
// undefined one, for example "42" (table reference, "Enum encoding").
func enumName(names []string, v int32) string {
	if v >= 0 && int(v) < len(names) && names[v] != "" {
		return names[v]
	}
	return strconv.FormatInt(int64(v), 10)
}

// From opentelemetry-proto: trace.proto Span.SpanKind and Status.StatusCode,
// logs.proto SeverityNumber, metrics.proto AggregationTemporality.
var (
	spanKindNames = []string{
		"SPAN_KIND_UNSPECIFIED", "SPAN_KIND_INTERNAL", "SPAN_KIND_SERVER", "SPAN_KIND_CLIENT",
		"SPAN_KIND_PRODUCER", "SPAN_KIND_CONSUMER",
	}
	statusCodeNames = []string{"STATUS_CODE_UNSET", "STATUS_CODE_OK", "STATUS_CODE_ERROR"}
	severityNames   = []string{
		"SEVERITY_NUMBER_UNSPECIFIED",
		"SEVERITY_NUMBER_TRACE", "SEVERITY_NUMBER_TRACE2", "SEVERITY_NUMBER_TRACE3", "SEVERITY_NUMBER_TRACE4",
		"SEVERITY_NUMBER_DEBUG", "SEVERITY_NUMBER_DEBUG2", "SEVERITY_NUMBER_DEBUG3", "SEVERITY_NUMBER_DEBUG4",
		"SEVERITY_NUMBER_INFO", "SEVERITY_NUMBER_INFO2", "SEVERITY_NUMBER_INFO3", "SEVERITY_NUMBER_INFO4",
		"SEVERITY_NUMBER_WARN", "SEVERITY_NUMBER_WARN2", "SEVERITY_NUMBER_WARN3", "SEVERITY_NUMBER_WARN4",
		"SEVERITY_NUMBER_ERROR", "SEVERITY_NUMBER_ERROR2", "SEVERITY_NUMBER_ERROR3", "SEVERITY_NUMBER_ERROR4",
		"SEVERITY_NUMBER_FATAL", "SEVERITY_NUMBER_FATAL2", "SEVERITY_NUMBER_FATAL3", "SEVERITY_NUMBER_FATAL4",
	}
	// Stored without the AGGREGATION_TEMPORALITY_ prefix.
	temporalityNames = []string{"UNSPECIFIED", "DELTA", "CUMULATIVE"}
)

func temporalityDefined(v int32) bool { return v >= 0 && int(v) < len(temporalityNames) }
