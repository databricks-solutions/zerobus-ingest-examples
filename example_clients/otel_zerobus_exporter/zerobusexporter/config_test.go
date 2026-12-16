package zerobusexporter

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/confmap/confmaptest"
	"go.opentelemetry.io/collector/exporter/exporterhelper"

	"github.com/databricks-solutions/zerobus-ingest-examples/example_clients/otel_zerobus_exporter/zerobusexporter/internal/metadata"
)

func TestLoadConfig(t *testing.T) {
	cm, err := confmaptest.LoadConf(filepath.Join("testdata", "config.yaml"))
	require.NoError(t, err)

	full := createDefaultConfig().(*Config)
	sub, err := cm.Sub(component.NewID(metadata.Type).String())
	require.NoError(t, err)
	require.NoError(t, sub.Unmarshal(full))
	require.NoError(t, full.Validate())
	assert.Equal(t, "main.otel.demo_otel_spans", full.Traces.Table)
	assert.Equal(t, "placeholder-client-id", full.Auth.ClientID)
	assert.Equal(t, StreamConfig{
		MaxInflight: 1000, MaxBufferedBytes: 64 << 20, RecoveryRetries: 4, RecoveryTimeout: 15 * time.Second,
		RecoveryBackoff: 2 * time.Second, LackOfAckTimeout: 60 * time.Second,
	}, full.Stream)
	assert.Len(t, full.Stream.options(), 6)
	assert.Equal(t, 30*time.Second, full.TimeoutConfig.Timeout)
	q := full.QueueConfig.Get()
	require.NotNil(t, q)
	assert.Equal(t, 10, q.NumConsumers)
	assert.Equal(t, int64(50000), q.Batch.Get().MaxSize)
	assert.Equal(t, 5*time.Second, full.BackOffConfig.InitialInterval)

	minimal := createDefaultConfig().(*Config)
	sub, err = cm.Sub(component.NewIDWithName(metadata.Type, "minimal").String())
	require.NoError(t, err)
	require.NoError(t, sub.Unmarshal(minimal))
	require.NoError(t, minimal.Validate())
	assert.Empty(t, minimal.Stream.options(), "omitted stream keys keep the SDK defaults")
}

func TestDefaultConfig(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	assert.Equal(t, 30*time.Second, cfg.TimeoutConfig.Timeout)
	q := cfg.QueueConfig.Get()
	require.NotNil(t, q, "the sending queue is on by default")
	b := q.Batch.Get()
	require.NotNil(t, b, "batching is on by default")
	assert.Equal(t, exporterhelper.RequestSizerTypeItems, b.Sizer)
	assert.Equal(t, int64(50000), b.MaxSize)
	assert.True(t, cfg.BackOffConfig.Enabled)
	assert.Error(t, cfg.Validate(), "the default config has no endpoint or credentials")
}

func validConfig() *Config {
	cfg := createDefaultConfig().(*Config)
	cfg.Endpoint = "https://workspace-id.zerobus.region.cloud.databricks.com"
	cfg.WorkspaceURL = "https://example.cloud.databricks.com"
	cfg.Auth = AuthConfig{ClientID: "id", ClientSecret: "secret"}
	cfg.Traces.Table = "c.s.t"
	return cfg
}

func TestValidate(t *testing.T) {
	require.NoError(t, validConfig().Validate())
	tests := map[string]struct {
		mod  func(*Config)
		want string
	}{
		"no endpoint":        {func(c *Config) { c.Endpoint = "" }, "endpoint is required"},
		"http endpoint":      {func(c *Config) { c.Endpoint = "http://x.zerobus.example.com" }, "endpoint must start with https://"},
		"no workspace":       {func(c *Config) { c.WorkspaceURL = "" }, "workspace_url is required"},
		"http workspace":     {func(c *Config) { c.WorkspaceURL = "http://example.cloud.databricks.com" }, "must start with https://"},
		"bad workspace":      {func(c *Config) { c.WorkspaceURL = "::nope" }, "is not a URL"},
		"no client id":       {func(c *Config) { c.Auth.ClientID = "" }, "auth.client_id is required"},
		"no client secret":   {func(c *Config) { c.Auth.ClientSecret = "" }, "auth.client_secret is required"},
		"no table":           {func(c *Config) { c.Traces.Table = "" }, "at least one of"},
		"two-part table":     {func(c *Config) { c.Logs.Table = "schema.table" }, "logs.table"},
		"empty table part":   {func(c *Config) { c.Metrics.Table = "c..t" }, "metrics.table"},
		"batch over the cap": {func(c *Config) { c.QueueConfig.Get().Batch.Get().MaxSize = 100_001 }, "max_size 100001"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			c := validConfig()
			tt.mod(c)
			err := c.Validate()
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.want)
		})
	}
	loop := validConfig()
	loop.WorkspaceURL = "http://127.0.0.1:8080"
	assert.NoError(t, loop.Validate(), "plain http is allowed for a loopback workspace URL, as in the SDK")
}
