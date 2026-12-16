package zerobusexporter

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/databricks/zerobus-sdk/purego/zerobus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/exporter/exporterhelper"
	"go.opentelemetry.io/collector/exporter/exportertest"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/databricks-solutions/zerobus-ingest-examples/example_clients/otel_zerobus_exporter/zerobusexporter/internal/fakezerobus"
	"github.com/databricks-solutions/zerobus-ingest-examples/example_clients/otel_zerobus_exporter/zerobusexporter/internal/metadata"
	pb "github.com/databricks-solutions/zerobus-ingest-examples/example_clients/otel_zerobus_exporter/zerobusexporter/internal/proto"
)

const (
	spansTable   = "main.otel.demo_otel_spans"
	logsTable    = "main.otel.demo_otel_logs"
	metricsTable = "main.otel.demo_otel_metrics"
)

func startFake(t *testing.T, h fakezerobus.Hooks) *fakezerobus.Server {
	t.Helper()
	srv, err := fakezerobus.Start(h)
	require.NoError(t, err)
	t.Cleanup(srv.Close)
	return srv
}

// testConfig points the exporter at the fake, with short SDK recovery timings.
func testConfig(t *testing.T, srv *fakezerobus.Server) *Config {
	t.Helper()
	cfg := createDefaultConfig().(*Config)
	cfg.Endpoint = srv.Endpoint
	cfg.WorkspaceURL = srv.WorkspaceURL
	cfg.Auth = AuthConfig{ClientID: "test-client", ClientSecret: "test-secret"}
	cfg.Traces.Table, cfg.Logs.Table, cfg.Metrics.Table = spansTable, logsTable, metricsTable
	cfg.Stream = StreamConfig{RecoveryRetries: 2, RecoveryBackoff: 10 * time.Millisecond, RecoveryTimeout: 2 * time.Second}
	tr := &http.Transport{}
	t.Cleanup(tr.CloseIdleConnections)
	cfg.sdkOptions = []zerobus.Option{zerobus.WithTLSConfig(srv.ClientTLS), zerobus.WithHTTPClient(&http.Client{Transport: tr})}
	cfg.tokenHTTPClient = &http.Client{Transport: tr}
	return cfg
}

func newTestExporter(t *testing.T, cfg *Config, sig signal, table string) *zerobusExporter {
	t.Helper()
	e, err := newExporter(cfg, exportertest.NewNopSettings(metadata.Type), sig, table)
	require.NoError(t, err)
	require.NoError(t, e.start(context.Background(), componenttest.NewNopHost()))
	t.Cleanup(func() { _ = e.shutdown(context.Background()) })
	return e
}

func testTraces(n int, seed byte) ptrace.Traces {
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("service.name", "checkout")
	ss := rs.ScopeSpans().AppendEmpty()
	for i := 0; i < n; i++ {
		s := ss.Spans().AppendEmpty()
		s.SetTraceID(pcommon.TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, seed, byte(i + 1)})
		s.SetSpanID(pcommon.SpanID{1, 2, 3, 4, 5, 6, seed, byte(i + 1)})
		s.SetName(fmt.Sprintf("span-%d-%d", seed, i))
		s.SetStartTimestamp(pcommon.NewTimestampFromTime(time.Now()))
		s.SetEndTimestamp(pcommon.NewTimestampFromTime(time.Now()))
	}
	return td
}

func ctxTimeout(t *testing.T, d time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

func TestExportAck(t *testing.T) {
	srv := startFake(t, fakezerobus.Hooks{})
	cfg := testConfig(t, srv)

	tr := newTestExporter(t, cfg, signalTraces, spansTable)
	require.NoError(t, tr.pushTraces(ctxTimeout(t, 10*time.Second), testTraces(3, 1)))

	lg := newTestExporter(t, cfg, signalLogs, logsTable)
	ld := plog.NewLogs()
	ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("hello")
	require.NoError(t, lg.pushLogs(ctxTimeout(t, 10*time.Second), ld))

	mt := newTestExporter(t, cfg, signalMetrics, metricsTable)
	md := pmetric.NewMetrics()
	m := md.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
	m.SetName("g")
	dp := m.SetEmptyGauge().DataPoints().AppendEmpty()
	dp.SetTimestamp(pcommon.NewTimestampFromTime(time.Now()))
	dp.SetIntValue(7)
	require.NoError(t, mt.pushMetrics(ctxTimeout(t, 10*time.Second), md))

	require.Len(t, srv.Acked(spansTable), 3)
	require.Len(t, srv.Acked(logsTable), 1)
	require.Len(t, srv.Acked(metricsTable), 1)

	// The records are rows of the table descriptor.
	row := dynamicpb.NewMessage(pb.Spans.Row)
	require.NoError(t, proto.Unmarshal(srv.Acked(spansTable)[0], row))
	assert.Equal(t, "0102030405060708090a0b0c0d0e0101", row.Get(pb.Spans.Row.Fields().ByName("trace_id")).String())
	assert.Equal(t, "checkout", row.Get(pb.Spans.Row.Fields().ByName("service_name")).String())
	assert.Equal(t, 3, srv.Opens(), "one stream per table")
}

func TestDelayedAck(t *testing.T) {
	var delay atomic.Int64
	srv := startFake(t, fakezerobus.Hooks{BeforeAck: func(fakezerobus.Batch) error {
		time.Sleep(time.Duration(delay.Load()))
		return nil
	}})
	e := newTestExporter(t, testConfig(t, srv), signalTraces, spansTable)

	// An ack that arrives within the timeout succeeds.
	delay.Store(int64(200 * time.Millisecond))
	start := time.Now()
	require.NoError(t, e.pushTraces(ctxTimeout(t, 5*time.Second), testTraces(2, 1)))
	assert.GreaterOrEqual(t, time.Since(start), 200*time.Millisecond, "push returns only after the ack")

	// An ack later than the timeout: retryable error, and the stream is dropped.
	delay.Store(int64(1500 * time.Millisecond))
	err := e.pushTraces(ctxTimeout(t, 300*time.Millisecond), testTraces(2, 2))
	require.Error(t, err)
	assert.False(t, consumererror.IsPermanent(err), "a late ack must be retried: %v", err)
	e.mu.Lock()
	assert.Nil(t, e.cur, "the timed-out stream is dropped")
	e.mu.Unlock()

	// The next export opens a fresh stream.
	delay.Store(0)
	require.NoError(t, e.pushTraces(ctxTimeout(t, 5*time.Second), testTraces(1, 3)))
	assert.Equal(t, 2, srv.Opens())
}

func TestStreamDropMidBatchSDKRecovers(t *testing.T) {
	var dropped atomic.Bool
	srv := startFake(t, fakezerobus.Hooks{BeforeAck: func(b fakezerobus.Batch) error {
		if b.Stream == 1 && dropped.CompareAndSwap(false, true) {
			return status.Error(codes.Unavailable, "fake: connection dropped mid-batch")
		}
		return nil
	}})
	e := newTestExporter(t, testConfig(t, srv), signalTraces, spansTable)

	require.NoError(t, e.pushTraces(ctxTimeout(t, 10*time.Second), testTraces(5, 1)))
	assert.True(t, dropped.Load())
	assert.Equal(t, 2, srv.Opens(), "the SDK reopened the stream")
	assert.Len(t, srv.Acked(spansTable), 5, "the SDK replayed the unacknowledged batch once")
	assert.Equal(t, 2, srv.Received(), "the batch was received twice: dropped, then replayed")
	e.mu.Lock()
	assert.Equal(t, 1, e.opened, "the exporter kept its stream; the SDK recovered it")
	e.mu.Unlock()
}

// A terminal stream failure (recovery exhausted) is returned as retryable, and
// exporterhelper's retry_on_failure resends the batch on a fresh stream.
func TestTerminalFailureRetriedByExporterhelper(t *testing.T) {
	srv := startFake(t, fakezerobus.Hooks{Open: func(n int, _ string) error {
		if n <= 3 { // the first stream: its open plus 2 recovery attempts
			return status.Error(codes.Unavailable, "fake: service unavailable")
		}
		return nil
	}})
	cfg := testConfig(t, srv)
	cfg.QueueConfig = configoptional.None[exporterhelper.QueueBatchConfig]()
	cfg.BackOffConfig.InitialInterval = 10 * time.Millisecond
	cfg.BackOffConfig.MaxInterval = 50 * time.Millisecond
	cfg.BackOffConfig.MaxElapsedTime = 20 * time.Second
	cfg.TimeoutConfig.Timeout = 10 * time.Second

	exp, err := NewFactory().CreateTraces(context.Background(), exportertest.NewNopSettings(metadata.Type), cfg)
	require.NoError(t, err)
	require.NoError(t, exp.Start(context.Background(), componenttest.NewNopHost()))
	defer func() { require.NoError(t, exp.Shutdown(context.Background())) }()

	require.NoError(t, exp.ConsumeTraces(context.Background(), testTraces(4, 1)))
	assert.Len(t, srv.Acked(spansTable), 4)
	assert.Equal(t, 4, srv.Opens(), "3 failed opens on the first stream, then a fresh stream")
}

func TestAuthErrorsArePermanent(t *testing.T) {
	for _, code := range []codes.Code{codes.Unauthenticated, codes.PermissionDenied} {
		t.Run(code.String(), func(t *testing.T) {
			srv := startFake(t, fakezerobus.Hooks{Open: func(int, string) error {
				return status.Error(code, "fake: "+code.String())
			}})
			e := newTestExporter(t, testConfig(t, srv), signalTraces, spansTable)
			err := e.pushTraces(ctxTimeout(t, 10*time.Second), testTraces(1, 1))
			require.Error(t, err)
			assert.True(t, consumererror.IsPermanent(err), "%v must be permanent: %v", code, err)
			assert.Equal(t, code, status.Code(err))
			// The SDK refreshes the credential once on a first-open auth
			// rejection, then gives up: 2 opens, 2 token mints.
			assert.Equal(t, 2, srv.Opens())
			assert.Equal(t, 2, srv.Mints())
		})
	}
}

func TestTokenEndpointRejectionIsPermanent(t *testing.T) {
	srv := startFake(t, fakezerobus.Hooks{})
	srv.RejectMints()
	e := newTestExporter(t, testConfig(t, srv), signalTraces, spansTable)
	err := e.pushTraces(ctxTimeout(t, 10*time.Second), testTraces(1, 1))
	require.Error(t, err)
	assert.True(t, consumererror.IsPermanent(err), "a 401 from the token endpoint must be permanent: %v", err)
	assert.Equal(t, 0, srv.Opens())
}

// Back-pressure: a blocked ingest holds the only consumer, the sending queue
// fills, and the queue refuses new data back to the caller.
func TestBackPressureFillsQueue(t *testing.T) {
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	srv := startFake(t, fakezerobus.Hooks{BeforeAck: func(fakezerobus.Batch) error {
		<-release
		return nil
	}})
	defer unblock()
	cfg := testConfig(t, srv)
	q := exporterhelper.NewDefaultQueueConfig()
	q.Sizer = exporterhelper.RequestSizerTypeRequests
	q.QueueSize = 2
	q.NumConsumers = 1
	q.Batch = configoptional.None[exporterhelper.BatchConfig]()
	cfg.QueueConfig = configoptional.Some(q)
	cfg.TimeoutConfig.Timeout = 10 * time.Second

	exp, err := NewFactory().CreateTraces(context.Background(), exportertest.NewNopSettings(metadata.Type), cfg)
	require.NoError(t, err)
	require.NoError(t, exp.Start(context.Background(), componenttest.NewNopHost()))

	var full error
	accepted := 0
	for i := 0; i < 20 && full == nil; i++ {
		if full = exp.ConsumeTraces(context.Background(), testTraces(1, byte(i))); full == nil {
			accepted++
		}
		time.Sleep(20 * time.Millisecond)
	}
	require.Error(t, full, "the queue must fill while the ingest is blocked")
	assert.ErrorIs(t, full, exporterhelper.ErrQueueIsFull)

	unblock()
	require.NoError(t, exp.Shutdown(ctxTimeout(t, 20*time.Second)))
	assert.GreaterOrEqual(t, accepted, 2, "the blocked consumer and the queue hold the first batches")
	assert.Len(t, srv.Acked(spansTable), accepted, "every accepted batch is sent once the ingest unblocks")
}

// The SDK itself blocks a caller when MaxInflight is reached, bounded by the
// export context.
func TestBackPressureSDKInflight(t *testing.T) {
	release := make(chan struct{})
	srv := startFake(t, fakezerobus.Hooks{BeforeAck: func(fakezerobus.Batch) error {
		<-release
		return nil
	}})
	cfg := testConfig(t, srv)
	cfg.Stream.MaxInflight = 1
	e := newTestExporter(t, cfg, signalTraces, spansTable)

	first := make(chan error, 1)
	go func() { first <- e.pushTraces(ctxTimeout(t, 10*time.Second), testTraces(1, 1)) }()
	require.True(t, fakezerobus.WaitFor(ctxTimeout(t, 5*time.Second), func() bool { return srv.Received() == 1 }))

	start := time.Now()
	err := e.pushTraces(ctxTimeout(t, 300*time.Millisecond), testTraces(1, 2))
	require.Error(t, err)
	assert.GreaterOrEqual(t, time.Since(start), 250*time.Millisecond, "the second push blocks until its deadline")
	assert.False(t, consumererror.IsPermanent(err))
	close(release)
	<-first
}

func TestShutdownFlushes(t *testing.T) {
	srv := startFake(t, fakezerobus.Hooks{BeforeAck: func(fakezerobus.Batch) error {
		time.Sleep(300 * time.Millisecond)
		return nil
	}})
	cfg := testConfig(t, srv)
	exp, err := NewFactory().CreateTraces(context.Background(), exportertest.NewNopSettings(metadata.Type), cfg)
	require.NoError(t, err)
	require.NoError(t, exp.Start(context.Background(), componenttest.NewNopHost()))
	require.NoError(t, exp.ConsumeTraces(context.Background(), testTraces(5, 1)))
	require.NoError(t, exp.Shutdown(ctxTimeout(t, 20*time.Second)))
	assert.Len(t, srv.Acked(spansTable), 5, "Shutdown drains the queue and flushes the stream")
}

func TestShutdownBoundedByContext(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	srv := startFake(t, fakezerobus.Hooks{BeforeAck: func(fakezerobus.Batch) error {
		<-release
		return nil
	}})
	e, err := newExporter(testConfig(t, srv), exportertest.NewNopSettings(metadata.Type), signalTraces, spansTable)
	require.NoError(t, err)
	require.NoError(t, e.start(context.Background(), componenttest.NewNopHost()))
	pushed := make(chan error, 1)
	go func() { pushed <- e.pushTraces(ctxTimeout(t, 30*time.Second), testTraces(1, 1)) }()
	require.True(t, fakezerobus.WaitFor(ctxTimeout(t, 5*time.Second), func() bool { return srv.Received() == 1 }))

	start := time.Now()
	_ = e.shutdown(ctxTimeout(t, 300*time.Millisecond))
	assert.Less(t, time.Since(start), 5*time.Second, "a stuck stream can't hold Shutdown past its context")
	err = <-pushed
	require.Error(t, err)
	assert.False(t, consumererror.IsPermanent(err), "the in-flight batch stays retryable")
	assert.ErrorIs(t, e.pushTraces(context.Background(), testTraces(1, 2)), errShutdown)
}

// Open question Q6: 10 concurrent push calls share one stream.
func TestConcurrentPush(t *testing.T) {
	srv := startFake(t, fakezerobus.Hooks{})
	e := newTestExporter(t, testConfig(t, srv), signalTraces, spansTable)
	var wg sync.WaitGroup
	errs := make([]error, 10)
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs[i] = e.pushTraces(ctxTimeout(t, 20*time.Second), testTraces(50, byte(i)))
		}(i)
	}
	wg.Wait()
	for _, err := range errs {
		require.NoError(t, err)
	}
	acked := srv.Acked(spansTable)
	require.Len(t, acked, 500)
	seen := map[string]bool{}
	for _, rec := range acked {
		row := dynamicpb.NewMessage(pb.Spans.Row)
		require.NoError(t, proto.Unmarshal(rec, row))
		seen[row.Get(pb.Spans.Row.Fields().ByName("span_id")).String()] = true
	}
	assert.Len(t, seen, 500, "every row arrives exactly once")
	assert.Equal(t, 1, srv.Opens(), "one shared stream")
}

func TestRejectedRecords(t *testing.T) {
	srv := startFake(t, fakezerobus.Hooks{})
	e := newTestExporter(t, testConfig(t, srv), signalTraces, spansTable)

	td := testTraces(2, 1)
	td.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).SetTraceID(pcommon.TraceID{})
	require.NoError(t, e.pushTraces(ctxTimeout(t, 10*time.Second), td), "valid rows are sent")
	assert.Len(t, srv.Acked(spansTable), 1)

	bad := testTraces(1, 2)
	bad.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).SetStartTimestamp(0)
	err := e.pushTraces(ctxTimeout(t, 10*time.Second), bad)
	require.Error(t, err)
	assert.True(t, consumererror.IsPermanent(err), "a batch with only rejected records is permanent")

	require.NoError(t, e.pushTraces(ctxTimeout(t, 10*time.Second), ptrace.NewTraces()), "an empty batch is a no-op")
}

func TestChunks(t *testing.T) {
	recs := make([][]byte, maxBatchRecords+5)
	for i := range recs {
		recs[i] = []byte{1}
	}
	c := chunks(recs)
	require.Len(t, c, 2)
	assert.Len(t, c[0], maxBatchRecords)

	big := make([]byte, chunkBytes/2)
	c = chunks([][]byte{big, big, big})
	assert.Len(t, c, 3, "chunks stay under the payload limit")
	assert.Empty(t, chunks(nil))
}

func TestRecordTooLargeRejected(t *testing.T) {
	srv := startFake(t, fakezerobus.Hooks{})
	e := newTestExporter(t, testConfig(t, srv), signalLogs, logsTable)
	ld := plog.NewLogs()
	lr := ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords()
	lr.AppendEmpty().Body().SetStr(string(make([]byte, chunkBytes)))
	lr.AppendEmpty().Body().SetStr("small")
	require.NoError(t, e.pushLogs(ctxTimeout(t, 10*time.Second), ld))
	assert.Len(t, srv.Acked(logsTable), 1)
}

func TestStartRejectsBadEndpoint(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.Endpoint = "http://insecure.example.com"
	cfg.WorkspaceURL = "https://example.cloud.databricks.com"
	cfg.Auth = AuthConfig{ClientID: "id", ClientSecret: "secret"}
	e, err := newExporter(cfg, exportertest.NewNopSettings(metadata.Type), signalTraces, spansTable)
	require.NoError(t, err)
	err = e.start(context.Background(), componenttest.NewNopHost())
	require.Error(t, err)
	assert.True(t, consumererror.IsPermanent(err))
	require.NoError(t, e.shutdown(context.Background()))
}

func TestFailClassification(t *testing.T) {
	srv := startFake(t, fakezerobus.Hooks{})
	e := newTestExporter(t, testConfig(t, srv), signalTraces, spansTable)
	ts, err := e.stream()
	require.NoError(t, err)
	err = e.fail(context.Background(), ts, errors.New("plain transient error"))
	assert.False(t, consumererror.IsPermanent(err))
}
