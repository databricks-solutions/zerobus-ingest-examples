package com.example.koog

import io.opentelemetry.sdk.common.CompletableResultCode
import io.opentelemetry.sdk.trace.data.SpanData
import io.opentelemetry.sdk.trace.export.SpanExporter
import java.util.concurrent.TimeUnit

/**
 * Passes the app's one OTLP exporter to each agent. Waits for each export to finish, and leaves the
 * shared exporter's shutdown to the app, so closing an agent doesn't cancel an export in flight.
 */
class WaitingSpanExporter(private val delegate: SpanExporter) : SpanExporter {
    override fun export(spans: Collection<SpanData>): CompletableResultCode {
        val result = delegate.export(spans).join(30, TimeUnit.SECONDS)
        return if (result.isSuccess) CompletableResultCode.ofSuccess() else CompletableResultCode.ofFailure()
    }

    override fun flush(): CompletableResultCode = delegate.flush()

    override fun shutdown(): CompletableResultCode = CompletableResultCode.ofSuccess()
}
