//go:generate mdatagen metadata.yaml

// Package zerobusexporter exports traces, logs, and metrics to the three
// OpenTelemetry Delta tables of Zerobus Ingest, over the Zerobus pure-Go SDK's
// gRPC streams with protobuf records.
package zerobusexporter // import "github.com/databricks-solutions/zerobus-ingest-examples/example_clients/otel_zerobus_exporter/zerobusexporter"
