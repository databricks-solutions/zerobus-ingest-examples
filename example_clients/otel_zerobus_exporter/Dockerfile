# Builds the otelcol-zerobus distribution with the OpenTelemetry Collector
# Builder and runs it on a distroless base. Both base images are pinned by
# digest. Build from this folder:
#   docker build -t otelcol-zerobus:0.1.0 .
# Set --build-arg GOPROXY=<url> to use another Go module proxy.

FROM golang:1.27.5@sha256:69a66737734b5ce5a8fd0d5f4a6f2cfa052d4c5771d9617947b0603680551deb AS build
ARG GOPROXY=https://proxy.golang.org,direct
ENV CGO_ENABLED=0 GOTOOLCHAIN=local GOPROXY=${GOPROXY} GOFLAGS=-trimpath
WORKDIR /src
RUN go install go.opentelemetry.io/collector/cmd/builder@v0.166.0
COPY builder-config.yaml ./
COPY zerobusexporter/ ./zerobusexporter/
RUN builder --config=builder-config.yaml
# The run stage's nonroot user must be able to read the default config,
# whatever the file mode in the build context.
COPY config.example.yaml ./
RUN chmod 0644 config.example.yaml

FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab
COPY --from=build /src/_build/otelcol-zerobus /otelcol-zerobus
COPY --from=build /src/config.example.yaml /etc/otelcol-zerobus/config.yaml
USER nonroot:nonroot
EXPOSE 4317 4318
ENTRYPOINT ["/otelcol-zerobus"]
CMD ["--config=/etc/otelcol-zerobus/config.yaml"]
