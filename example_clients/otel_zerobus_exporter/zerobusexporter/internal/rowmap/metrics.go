package rowmap // import "github.com/databricks-solutions/zerobus-ingest-examples/example_clients/otel_zerobus_exporter/zerobusexporter/internal/rowmap"

import (
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"

	pb "github.com/databricks-solutions/zerobus-ingest-examples/example_clients/otel_zerobus_exporter/zerobusexporter/internal/proto"
)

// Rejection reasons for metric data points (table reference, "Rejected records").
const (
	ReasonMissingMetricName        = "missing_metric_name"
	ReasonInvalidTemporality       = "invalid_aggregation_temporality"
	ReasonMissingTime              = "missing_time"
	ReasonMissingValue             = "missing_value"
	ReasonBucketCountsMissing      = "histogram_missing_bucket_counts"
	ReasonBucketCountsLength       = "histogram_bucket_counts_length"
	ReasonBucketCountsSum          = "bucket_counts_sum_mismatch"
	ReasonZeroCountNonZeroSum      = "zero_count_nonzero_sum"
	ReasonUnsupportedMetricType    = "unsupported_metric_type"
	metricTypeGauge                = "gauge"
	metricTypeSum                  = "sum"
	metricTypeHistogram            = "histogram"
	metricTypeExponentialHistogram = "exponential_histogram"
	metricTypeSummary              = "summary"
)

// Metrics maps every metric data point to a row of the metrics table.
// record_id is left NULL.
func Metrics(md pmetric.Metrics) Rows {
	var out Rows
	rms := md.ResourceMetrics()
	for i := 0; i < rms.Len(); i++ {
		rm := rms.At(i)
		sms := rm.ScopeMetrics()
		for j := 0; j < sms.Len(); j++ {
			sm := sms.At(j)
			h := header{
				resource: rm.Resource(), resourceSchema: rm.SchemaUrl(),
				scope: sm.Scope(), scopeSchema: sm.SchemaUrl(), scopeSchemaCol: "metric_schema_url",
			}
			ms := sm.Metrics()
			for k := 0; k < ms.Len(); k++ {
				mapMetric(&out, h, ms.At(k))
			}
		}
	}
	return out
}

func dataPointCount(m pmetric.Metric) int {
	switch m.Type() {
	case pmetric.MetricTypeGauge:
		return m.Gauge().DataPoints().Len()
	case pmetric.MetricTypeSum:
		return m.Sum().DataPoints().Len()
	case pmetric.MetricTypeHistogram:
		return m.Histogram().DataPoints().Len()
	case pmetric.MetricTypeExponentialHistogram:
		return m.ExponentialHistogram().DataPoints().Len()
	case pmetric.MetricTypeSummary:
		return m.Summary().DataPoints().Len()
	default:
		return 0
	}
}

func mapMetric(out *Rows, h header, m pmetric.Metric) {
	n := dataPointCount(m)
	// A metric with no name, or an undefined aggregation_temporality, has all
	// of its data points rejected.
	if m.Name() == "" {
		out.reject(ReasonMissingMetricName, n)
		return
	}
	var temporality pmetric.AggregationTemporality
	switch m.Type() {
	case pmetric.MetricTypeSum:
		temporality = m.Sum().AggregationTemporality()
	case pmetric.MetricTypeHistogram:
		temporality = m.Histogram().AggregationTemporality()
	case pmetric.MetricTypeExponentialHistogram:
		temporality = m.ExponentialHistogram().AggregationTemporality()
	case pmetric.MetricTypeEmpty:
		return // no data points
	}
	if !temporalityDefined(int32(temporality)) {
		out.reject(ReasonInvalidTemporality, n)
		return
	}
	temporalityName := enumName(temporalityNames, int32(temporality))

	base := func(start, ts pcommon.Timestamp, metricType string) row {
		r := newRow(pb.Metrics.Row)
		setTime(r, uint64(ts))
		h.apply(r)
		if start != 0 {
			r.u64("start_time_unix_nano", uint64(start))
		}
		r.u64("time_unix_nano", uint64(ts))
		r.str("name", m.Name())
		r.str("description", m.Description())
		r.str("unit", m.Unit())
		r.str("metric_type", metricType)
		r.str("metadata", attributesJSON(m.Metadata()))
		return r
	}
	emit := func(r row, reason string) {
		if reason != "" {
			out.reject(reason, 1)
			return
		}
		out.Messages = append(out.Messages, r.m.Interface())
	}

	switch m.Type() {
	case pmetric.MetricTypeGauge:
		dps := m.Gauge().DataPoints()
		for i := 0; i < dps.Len(); i++ {
			dp := dps.At(i)
			if reason := numberCheck(dp); reason != "" {
				emit(row{}, reason)
				continue
			}
			r := base(dp.StartTimestamp(), dp.Timestamp(), metricTypeGauge)
			numberPoint(r.sub(metricTypeGauge), dp)
			emit(r, "")
		}
	case pmetric.MetricTypeSum:
		dps := m.Sum().DataPoints()
		for i := 0; i < dps.Len(); i++ {
			dp := dps.At(i)
			if reason := numberCheck(dp); reason != "" {
				emit(row{}, reason)
				continue
			}
			r := base(dp.StartTimestamp(), dp.Timestamp(), metricTypeSum)
			s := r.sub(metricTypeSum)
			numberPoint(s, dp)
			s.str("aggregation_temporality", temporalityName)
			s.boolean("is_monotonic", m.Sum().IsMonotonic())
			emit(r, "")
		}
	case pmetric.MetricTypeHistogram:
		dps := m.Histogram().DataPoints()
		for i := 0; i < dps.Len(); i++ {
			dp := dps.At(i)
			if reason := histogramCheck(dp); reason != "" {
				emit(row{}, reason)
				continue
			}
			r := base(dp.StartTimestamp(), dp.Timestamp(), metricTypeHistogram)
			s := r.sub(metricTypeHistogram)
			s.u64("count", dp.Count())
			if dp.HasSum() {
				s.f64("sum", dp.Sum())
			}
			for _, c := range dp.BucketCounts().AsRaw() {
				s.addI64("bucket_counts", int64(c)) //nolint:gosec // documented wrap
			}
			for _, b := range dp.ExplicitBounds().AsRaw() {
				s.addF64("explicit_bounds", b)
			}
			exemplars(s, dp.Exemplars())
			s.str("attributes", attributesJSON(dp.Attributes()))
			s.u32("flags", uint32(dp.Flags()))
			if dp.HasMin() {
				s.f64("min", dp.Min())
			}
			if dp.HasMax() {
				s.f64("max", dp.Max())
			}
			s.str("aggregation_temporality", temporalityName)
			emit(r, "")
		}
	case pmetric.MetricTypeExponentialHistogram:
		dps := m.ExponentialHistogram().DataPoints()
		for i := 0; i < dps.Len(); i++ {
			dp := dps.At(i)
			if reason := expHistogramCheck(dp); reason != "" {
				emit(row{}, reason)
				continue
			}
			r := base(dp.StartTimestamp(), dp.Timestamp(), metricTypeExponentialHistogram)
			s := r.sub(metricTypeExponentialHistogram)
			s.str("attributes", attributesJSON(dp.Attributes()))
			s.u64("count", dp.Count())
			if dp.HasSum() {
				s.f64("sum", dp.Sum())
			}
			s.i32("scale", dp.Scale())
			s.u64("zero_count", dp.ZeroCount())
			buckets(s.sub("positive_bucket"), dp.Positive())
			buckets(s.sub("negative_bucket"), dp.Negative())
			s.u32("flags", uint32(dp.Flags()))
			exemplars(s, dp.Exemplars())
			if dp.HasMin() {
				s.f64("min", dp.Min())
			}
			if dp.HasMax() {
				s.f64("max", dp.Max())
			}
			s.f64("zero_threshold", dp.ZeroThreshold())
			s.str("aggregation_temporality", temporalityName)
			emit(r, "")
		}
	case pmetric.MetricTypeSummary:
		dps := m.Summary().DataPoints()
		for i := 0; i < dps.Len(); i++ {
			dp := dps.At(i)
			if reason := summaryCheck(dp); reason != "" {
				emit(row{}, reason)
				continue
			}
			r := base(dp.StartTimestamp(), dp.Timestamp(), metricTypeSummary)
			s := r.sub(metricTypeSummary)
			s.u64("count", dp.Count())
			s.f64("sum", dp.Sum())
			qs := dp.QuantileValues()
			for j := 0; j < qs.Len(); j++ {
				q := s.add("quantile_values")
				q.f64("quantile", qs.At(j).Quantile())
				q.f64("value", qs.At(j).Value())
			}
			s.str("attributes", attributesJSON(dp.Attributes()))
			s.u32("flags", uint32(dp.Flags()))
			emit(r, "")
		}
	default:
		out.reject(ReasonUnsupportedMetricType, n)
	}
}

// numberPoint fills a gauge or sum struct. as_int values become DOUBLE, which
// is exact only up to 2^53 (table reference, "Numeric precision").
func numberPoint(s row, dp pmetric.NumberDataPoint) {
	switch dp.ValueType() {
	case pmetric.NumberDataPointValueTypeDouble:
		s.f64("value", dp.DoubleValue())
	case pmetric.NumberDataPointValueTypeInt:
		s.f64("value", float64(dp.IntValue()))
	}
	exemplars(s, dp.Exemplars())
	s.str("attributes", attributesJSON(dp.Attributes()))
	s.u32("flags", uint32(dp.Flags()))
}

func exemplars(s row, es pmetric.ExemplarSlice) {
	for i := 0; i < es.Len(); i++ {
		e := es.At(i)
		er := s.add("exemplars")
		er.u64("time_unix_nano", uint64(e.Timestamp()))
		switch e.ValueType() {
		case pmetric.ExemplarValueTypeDouble:
			er.f64("value", e.DoubleValue())
		case pmetric.ExemplarValueTypeInt:
			er.f64("value", float64(e.IntValue()))
		}
		// Exemplar IDs are stored hex-encoded as received, without validation.
		sid, _ := spanIDHex(e.SpanID())
		tid, _ := traceIDHex(e.TraceID())
		er.str("span_id", sid)
		er.str("trace_id", tid)
		er.str("filtered_attributes", attributesJSON(e.FilteredAttributes()))
	}
}

func buckets(s row, b pmetric.ExponentialHistogramDataPointBuckets) {
	s.i32("offset", b.Offset())
	for _, c := range b.BucketCounts().AsRaw() {
		s.addI64("bucket_counts", int64(c)) //nolint:gosec // documented wrap
	}
}

// Data points with the NO_RECORDED_VALUE flag skip the value, count, sum, and
// bucket checks.

func numberCheck(dp pmetric.NumberDataPoint) string {
	if dp.Timestamp() == 0 {
		return ReasonMissingTime
	}
	if !dp.Flags().NoRecordedValue() && dp.ValueType() == pmetric.NumberDataPointValueTypeEmpty {
		return ReasonMissingValue
	}
	return ""
}

func histogramCheck(dp pmetric.HistogramDataPoint) string {
	if dp.Timestamp() == 0 {
		return ReasonMissingTime
	}
	if dp.Flags().NoRecordedValue() {
		return ""
	}
	bc, bounds := dp.BucketCounts(), dp.ExplicitBounds()
	if bounds.Len() > 0 && bc.Len() == 0 {
		return ReasonBucketCountsMissing
	}
	// A histogram with no buckets at all (count and sum only) is valid OTLP.
	if bc.Len() > 0 {
		if bc.Len() != bounds.Len()+1 {
			return ReasonBucketCountsLength
		}
		if sumUint(bc.AsRaw()) != dp.Count() {
			return ReasonBucketCountsSum
		}
	}
	if dp.Count() == 0 && dp.HasSum() && dp.Sum() != 0 {
		return ReasonZeroCountNonZeroSum
	}
	return ""
}

func expHistogramCheck(dp pmetric.ExponentialHistogramDataPoint) string {
	if dp.Timestamp() == 0 {
		return ReasonMissingTime
	}
	if dp.Flags().NoRecordedValue() {
		return ""
	}
	total := sumUint(dp.Positive().BucketCounts().AsRaw()) +
		sumUint(dp.Negative().BucketCounts().AsRaw()) + dp.ZeroCount()
	if total != dp.Count() {
		return ReasonBucketCountsSum
	}
	if dp.Count() == 0 && dp.HasSum() && dp.Sum() != 0 {
		return ReasonZeroCountNonZeroSum
	}
	return ""
}

func summaryCheck(dp pmetric.SummaryDataPoint) string {
	if dp.Timestamp() == 0 {
		return ReasonMissingTime
	}
	if dp.Flags().NoRecordedValue() {
		return ""
	}
	if dp.Count() == 0 && dp.Sum() != 0 {
		return ReasonZeroCountNonZeroSum
	}
	return ""
}

func sumUint(v []uint64) uint64 {
	var s uint64
	for _, x := range v {
		s += x
	}
	return s
}
