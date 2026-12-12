# Standalone targets. On a donation to opentelemetry-collector-contrib this
# file becomes `include ../../Makefile.Common`.
MDATAGEN_VERSION    := v0.166.0
GOVULNCHECK_VERSION := v1.10.0

.PHONY: generate fmt vet test vulncheck

generate:
	mdatagen metadata.yaml

fmt:
	gofmt -l -w .

vet:
	go vet ./...

test:
	go test -race -cover ./...

vulncheck:
	go run golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION) ./...
