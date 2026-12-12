package zerobusexporter

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/exporter/exportertest"

	"github.com/databricks-solutions/zerobus-ingest-examples/example_clients/otel_zerobus_exporter/zerobusexporter/internal/fakezerobus"
	"github.com/databricks-solutions/zerobus-ingest-examples/example_clients/otel_zerobus_exporter/zerobusexporter/internal/metadata"
)

func TestFactoryMissingTable(t *testing.T) {
	f := NewFactory()
	set := exportertest.NewNopSettings(metadata.Type)
	cfg := validConfig()
	cfg.Traces.Table = ""
	_, err := f.CreateTraces(context.Background(), set, cfg)
	assert.ErrorContains(t, err, "traces.table")
	_, err = f.CreateLogs(context.Background(), set, cfg)
	assert.ErrorContains(t, err, "logs.table")
	_, err = f.CreateMetrics(context.Background(), set, cfg)
	assert.ErrorContains(t, err, "metrics.table")
}

// The lifecycle against the in-process fake: create, start, shut down, for
// each signal (the generated lifecycle test is skipped because it would dial
// the placeholder endpoint).
func TestFactoryLifecycle(t *testing.T) {
	srv, err := fakezerobus.Start(fakezerobus.Hooks{})
	require.NoError(t, err)
	defer srv.Close()
	cfg := testConfig(t, srv)
	f := NewFactory()
	set := exportertest.NewNopSettings(metadata.Type)
	host := componenttest.NewNopHost()

	tr, err := f.CreateTraces(context.Background(), set, cfg)
	require.NoError(t, err)
	require.NoError(t, tr.Start(context.Background(), host))
	require.NoError(t, tr.Shutdown(context.Background()))

	lg, err := f.CreateLogs(context.Background(), set, cfg)
	require.NoError(t, err)
	require.NoError(t, lg.Start(context.Background(), host))
	require.NoError(t, lg.Shutdown(context.Background()))

	mt, err := f.CreateMetrics(context.Background(), set, cfg)
	require.NoError(t, err)
	require.NoError(t, mt.Start(context.Background(), host))
	require.NoError(t, mt.Shutdown(context.Background()))
}
