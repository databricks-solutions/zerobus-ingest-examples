package zerobusexporter // import "github.com/databricks-solutions/zerobus-ingest-examples/example_clients/otel_zerobus_exporter/zerobusexporter"

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/databricks/zerobus-sdk/purego/zerobus"
	"go.opentelemetry.io/collector/config/configopaque"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/config/configretry"
	"go.opentelemetry.io/collector/exporter/exporterhelper"
)

// maxBatchRecords is the SDK's per-call record limit (DefaultMaxBatchRecords
// in purego/internal/stream/core.go at purego/v0.1.0).
const maxBatchRecords = 100_000

// Config is the Zerobus exporter configuration.
type Config struct {
	// Endpoint is the Zerobus Ingest server endpoint,
	// https://<workspace-id>.zerobus.<region>.cloud.databricks.com.
	Endpoint string `mapstructure:"endpoint"`
	// WorkspaceURL is the workspace URL. The OAuth token URL is
	// <workspace_url>/oidc/v1/token.
	WorkspaceURL string `mapstructure:"workspace_url"`
	// Auth holds the service principal's OAuth client credentials.
	Auth AuthConfig `mapstructure:"auth"`
	// Traces, Logs, and Metrics name the table for each signal.
	Traces  TableConfig `mapstructure:"traces"`
	Logs    TableConfig `mapstructure:"logs"`
	Metrics TableConfig `mapstructure:"metrics"`
	// Stream tunes the SDK stream. Zero values keep the SDK defaults.
	Stream StreamConfig `mapstructure:"stream"`

	TimeoutConfig exporterhelper.TimeoutConfig                             `mapstructure:",squash"`
	QueueConfig   configoptional.Optional[exporterhelper.QueueBatchConfig] `mapstructure:"sending_queue"`
	BackOffConfig configretry.BackOffConfig                                `mapstructure:"retry_on_failure"`

	// sdkOptions and streamOptions are extra SDK options, set by tests only
	// (for example the fake server's TLS settings).
	sdkOptions      []zerobus.Option
	streamOptions   []zerobus.StreamOption
	tokenHTTPClient *http.Client
}

// AuthConfig holds OAuth machine-to-machine credentials.
type AuthConfig struct {
	ClientID     string              `mapstructure:"client_id"`
	ClientSecret configopaque.String `mapstructure:"client_secret"`
}

// TableConfig names one Unity Catalog table, <catalog>.<schema>.<table>.
type TableConfig struct {
	Table string `mapstructure:"table"`
}

// StreamConfig maps to the SDK stream options of the same names.
type StreamConfig struct {
	MaxInflight      int           `mapstructure:"max_inflight"`
	MaxBufferedBytes int64         `mapstructure:"max_buffered_bytes"`
	RecoveryRetries  int           `mapstructure:"recovery_retries"`
	RecoveryTimeout  time.Duration `mapstructure:"recovery_timeout"`
	RecoveryBackoff  time.Duration `mapstructure:"recovery_backoff"`
	LackOfAckTimeout time.Duration `mapstructure:"lack_of_ack_timeout"`
}

func (s StreamConfig) options() []zerobus.StreamOption {
	var o []zerobus.StreamOption
	if s.MaxInflight > 0 {
		o = append(o, zerobus.WithMaxInflight(s.MaxInflight))
	}
	if s.MaxBufferedBytes > 0 {
		o = append(o, zerobus.WithMaxBufferedPayloadBytes(s.MaxBufferedBytes))
	}
	if s.RecoveryRetries > 0 {
		o = append(o, zerobus.WithRecoveryRetries(s.RecoveryRetries))
	}
	if s.RecoveryTimeout > 0 {
		o = append(o, zerobus.WithRecoveryTimeout(s.RecoveryTimeout))
	}
	if s.RecoveryBackoff > 0 {
		o = append(o, zerobus.WithRecoveryBackoff(s.RecoveryBackoff))
	}
	if s.LackOfAckTimeout > 0 {
		o = append(o, zerobus.WithLackOfAckTimeout(s.LackOfAckTimeout))
	}
	return o
}

// Validate checks the configuration.
func (c *Config) Validate() error {
	var errs []error
	if c.Endpoint == "" {
		errs = append(errs, errors.New("endpoint is required"))
	} else if !strings.HasPrefix(strings.ToLower(c.Endpoint), "https://") {
		errs = append(errs, errors.New("endpoint must start with https://"))
	}
	if c.WorkspaceURL == "" {
		errs = append(errs, errors.New("workspace_url is required"))
	} else if err := validateWorkspaceURL(c.WorkspaceURL); err != nil {
		errs = append(errs, err)
	}
	if c.Auth.ClientID == "" {
		errs = append(errs, errors.New("auth.client_id is required"))
	}
	if c.Auth.ClientSecret == "" {
		errs = append(errs, errors.New("auth.client_secret is required"))
	}
	if c.Traces.Table == "" && c.Logs.Table == "" && c.Metrics.Table == "" {
		errs = append(errs, errors.New("at least one of traces.table, logs.table, or metrics.table is required"))
	}
	for name, t := range map[string]string{"traces": c.Traces.Table, "logs": c.Logs.Table, "metrics": c.Metrics.Table} {
		if t != "" && !threePart(t) {
			errs = append(errs, fmt.Errorf("%s.table %q must be <catalog>.<schema>.<table>", name, t))
		}
	}
	if q := c.QueueConfig.Get(); q != nil {
		if b := q.Batch.Get(); b != nil && b.Sizer == exporterhelper.RequestSizerTypeItems && b.MaxSize > maxBatchRecords {
			errs = append(errs, fmt.Errorf("sending_queue.batch.max_size %d is above the SDK's %d records per call",
				b.MaxSize, maxBatchRecords))
		}
	}
	return errors.Join(errs...)
}

func threePart(name string) bool {
	parts := strings.Split(name, ".")
	if len(parts) != 3 {
		return false
	}
	for _, p := range parts {
		if strings.TrimSpace(p) == "" {
			return false
		}
	}
	return true
}

// validateWorkspaceURL accepts https, and plain http only for a loopback host,
// as the SDK does.
func validateWorkspaceURL(s string) error {
	u, err := url.Parse(s)
	if err != nil || u.Host == "" {
		return fmt.Errorf("workspace_url %q is not a URL", s)
	}
	switch u.Scheme {
	case "https":
		return nil
	case "http":
		if ip := net.ParseIP(u.Hostname()); (ip != nil && ip.IsLoopback()) || u.Hostname() == "localhost" {
			return nil
		}
	}
	return fmt.Errorf("workspace_url %q must start with https://", s)
}
