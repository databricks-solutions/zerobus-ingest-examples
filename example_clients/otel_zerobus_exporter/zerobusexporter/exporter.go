package zerobusexporter // import "github.com/databricks-solutions/zerobus-ingest-examples/example_clients/otel_zerobus_exporter/zerobusexporter"

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/databricks/zerobus-sdk/purego/zerobus"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"

	"github.com/databricks-solutions/zerobus-ingest-examples/example_clients/otel_zerobus_exporter/zerobusexporter/internal/metadata"
	pb "github.com/databricks-solutions/zerobus-ingest-examples/example_clients/otel_zerobus_exporter/zerobusexporter/internal/proto"
	"github.com/databricks-solutions/zerobus-ingest-examples/example_clients/otel_zerobus_exporter/zerobusexporter/internal/rowmap"
)

type signal string

const (
	signalTraces  signal = "traces"
	signalLogs    signal = "logs"
	signalMetrics signal = "metrics"

	// maxPayloadBytes is the SDK's encoded batch limit, DefaultMaxPayloadBytes
	// (10 MiB - 64 KiB) at purego/v0.1.0. Chunks stay under it with a margin.
	maxPayloadBytes = 10*1024*1024 - 64*1024
	chunkBytes      = maxPayloadBytes - 16*1024
	// recordOverhead bounds the framing of one record inside a batch.
	recordOverhead = 8

	reasonRecordTooLarge = "record_too_large"
)

var errShutdown = errors.New("zerobus: exporter is shut down")

// tableStream is one SDK stream with its own SDK instance. Dropping a failed
// stream with SDK.Close terminates it without waiting on a flush.
type tableStream struct {
	sdk     *zerobus.SDK
	st      *zerobus.Stream
	retired atomic.Bool
}

type zerobusExporter struct {
	cfg        *Config
	logger     *zap.Logger
	signal     signal
	table      string
	descriptor []byte
	appName    string
	// tokens is shared by every stream the exporter opens, so a re-open reuses
	// a token that is still valid.
	tokens    *tokenProvider
	telemetry *metadata.TelemetryBuilder
	sigAttr   attribute.KeyValue

	mu         sync.Mutex
	cur        *tableStream
	opened     int
	isShutdown bool
	closing    sync.WaitGroup
}

func newExporter(c *Config, set exporter.Settings, sig signal, table string) (*zerobusExporter, error) {
	tb, err := metadata.NewTelemetryBuilder(set.TelemetrySettings)
	if err != nil {
		return nil, err
	}
	var desc []byte
	switch sig {
	case signalTraces:
		desc = pb.Spans.Descriptor
	case signalLogs:
		desc = pb.Logs.Descriptor
	case signalMetrics:
		desc = pb.Metrics.Descriptor
	}
	return &zerobusExporter{
		cfg: c, logger: set.Logger, signal: sig, table: table, descriptor: desc,
		appName:   "otelcol-zerobusexporter/" + set.BuildInfo.Version,
		telemetry: tb, sigAttr: attribute.String("signal", string(sig)),
	}, nil
}

// start opens the stream. The SDK opens it asynchronously, so start doesn't
// wait on the network; an open failure surfaces on the first export.
func (e *zerobusExporter) start(_ context.Context, _ component.Host) error {
	_, err := e.stream()
	return err
}

// stream returns the current stream, opening a new one if there is none or
// the last one has failed.
func (e *zerobusExporter) stream() (*tableStream, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.isShutdown {
		return nil, errShutdown
	}
	if e.cur != nil && !e.cur.st.IsClosed() {
		return e.cur, nil
	}
	if e.cur != nil {
		e.retireLocked(e.cur)
	}
	opts := append([]zerobus.Option{zerobus.WithApplicationName(e.appName)}, e.cfg.sdkOptions...)
	sdk, err := zerobus.New(e.cfg.Endpoint, e.cfg.WorkspaceURL, opts...)
	if err != nil {
		return nil, consumererror.NewPermanent(err)
	}
	sopts := append([]zerobus.StreamOption{zerobus.WithProto(e.descriptor)}, e.cfg.Stream.options()...)
	sopts = append(sopts, e.cfg.streamOptions...)
	if e.tokens == nil {
		tp, tErr := newTokenProvider(e.cfg.WorkspaceURL, e.cfg.Endpoint, e.cfg.Auth.ClientID,
			string(e.cfg.Auth.ClientSecret), e.cfg.tokenHTTPClient)
		if tErr != nil {
			_ = sdk.Close()
			return nil, consumererror.NewPermanent(tErr)
		}
		e.tokens = tp
	}
	st, err := sdk.CreateStreamWithProvider(context.Background(), e.table, e.tokens, sopts...)
	if err != nil {
		_ = sdk.Close()
		if zerobus.Retryable(err) {
			return nil, err
		}
		return nil, consumererror.NewPermanent(err)
	}
	if e.opened > 0 {
		e.telemetry.ExporterZerobusStreamRecoveries.Add(context.Background(), 1, metric.WithAttributes(e.sigAttr))
		e.logger.Info("Opened a new Zerobus stream after the previous one failed", zap.String("table", e.table))
	}
	e.opened++
	e.cur = &tableStream{sdk: sdk, st: st}
	return e.cur, nil
}

func (e *zerobusExporter) retire(ts *tableStream) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.retireLocked(ts)
}

// retireLocked drops a stream: later exports open a new one. Exports still
// waiting on the old stream get an error and are retried by exporterhelper.
func (e *zerobusExporter) retireLocked(ts *tableStream) {
	if !ts.retired.CompareAndSwap(false, true) {
		return
	}
	if e.cur == ts {
		e.cur = nil
	}
	e.closing.Add(1)
	go func() {
		defer e.closing.Done()
		_ = ts.sdk.Close()
	}()
}

func (e *zerobusExporter) pushTraces(ctx context.Context, td ptrace.Traces) error {
	return e.push(ctx, rowmap.Traces(td))
}

func (e *zerobusExporter) pushLogs(ctx context.Context, ld plog.Logs) error {
	return e.push(ctx, rowmap.Logs(ld))
}

func (e *zerobusExporter) pushMetrics(ctx context.Context, md pmetric.Metrics) error {
	return e.push(ctx, rowmap.Metrics(md))
}

func (e *zerobusExporter) push(ctx context.Context, rows rowmap.Rows) error {
	all, err := rows.Marshal()
	if err != nil {
		return consumererror.NewPermanent(err)
	}
	records := all[:0]
	for _, r := range all {
		if len(r)+recordOverhead > chunkBytes {
			rows.Rejected = addReason(rows.Rejected, reasonRecordTooLarge)
			continue
		}
		records = append(records, r)
	}
	if n := rows.RejectedCount(); n > 0 {
		for reason, c := range rows.Rejected {
			e.telemetry.ExporterZerobusRejectedItems.Add(ctx, int64(c),
				metric.WithAttributes(e.sigAttr, attribute.String("reason", reason)))
		}
		e.logger.Warn("Records not sent: they break a documented rejection rule of the OpenTelemetry tables",
			zap.String("table", e.table), zap.Int("rejected", n), zap.Int("sent", len(records)),
			zap.String("first_reason", rows.FirstReason()))
		if len(records) == 0 {
			return consumererror.NewPermanent(fmt.Errorf("zerobus: all %d %s records rejected, first reason %s",
				n, e.signal, rows.FirstReason()))
		}
	}
	if len(records) == 0 {
		return nil
	}

	ts, err := e.stream()
	if err != nil {
		return err
	}
	last := int64(-1)
	for _, chunk := range chunks(records) {
		off, err := ts.st.IngestRecordsOffsetContext(ctx, chunk)
		if err != nil {
			return e.fail(ctx, ts, err)
		}
		last = off
	}
	// One wait per batch: queue every chunk first, then wait for the last
	// offset. An acknowledged offset means the records are durable.
	if err := ts.st.WaitForOffsetContext(ctx, last); err != nil {
		return e.fail(ctx, ts, err)
	}
	return nil
}

// fail classifies an ingest error. Permanent errors are not retried by
// exporterhelper; every other error is, on a fresh stream if the old one failed.
func (e *zerobusExporter) fail(ctx context.Context, ts *tableStream, err error) error {
	switch {
	case ts.retired.Load():
		// Another export dropped this stream; retry on the next one.
		return fmt.Errorf("zerobus: %s stream was replaced: %w", e.signal, err)
	case ctx.Err() != nil || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled):
		// The wait passed the export timeout: drop the stream and retry.
		e.retire(ts)
		return fmt.Errorf("zerobus: %s export not acknowledged in time: %w", e.signal, err)
	case zerobus.Retryable(err):
		if ts.st.IsClosed() {
			e.retire(ts)
		}
		return err
	default:
		// For example UNAUTHENTICATED after the SDK's credential refresh,
		// PERMISSION_DENIED, NOT_FOUND, or INVALID_ARGUMENT.
		e.retire(ts)
		return consumererror.NewPermanent(err)
	}
}

// shutdown flushes the stream within ctx, then closes it. If the flush
// doesn't finish in time, SDK.Close ends the stream without waiting.
func (e *zerobusExporter) shutdown(ctx context.Context) error {
	e.mu.Lock()
	ts := e.cur
	e.cur = nil
	e.isShutdown = true
	e.mu.Unlock()

	var err error
	if ts != nil && ts.retired.CompareAndSwap(false, true) {
		if ferr := ts.st.FlushContext(ctx); ferr == nil {
			err = ts.st.Close()
		} else {
			e.logger.Warn("Zerobus stream not flushed before shutdown", zap.String("table", e.table), zap.Error(ferr))
		}
		err = errors.Join(err, ts.sdk.Close())
	}
	e.closing.Wait()
	e.telemetry.Shutdown()
	return err
}

// chunks splits records under the SDK's per-call record and byte limits.
func chunks(records [][]byte) [][][]byte {
	var out [][][]byte
	start, size := 0, 0
	for i, r := range records {
		n := len(r) + recordOverhead
		if i > start && (i-start >= maxBatchRecords || size+n > chunkBytes) {
			out = append(out, records[start:i])
			start, size = i, 0
		}
		size += n
	}
	if start < len(records) {
		out = append(out, records[start:])
	}
	return out
}

func addReason(m map[string]int, reason string) map[string]int {
	if m == nil {
		m = map[string]int{}
	}
	m[reason]++
	return m
}
