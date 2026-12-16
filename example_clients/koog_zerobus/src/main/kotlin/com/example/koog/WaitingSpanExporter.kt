package com.example.koog

import io.opentelemetry.exporter.internal.FailedExportException
import io.opentelemetry.sdk.common.CompletableResultCode
import io.opentelemetry.sdk.trace.data.SpanData
import io.opentelemetry.sdk.trace.export.SpanExporter
import java.util.concurrent.TimeUnit

/**
 * Passes the app's one OTLP exporter to each agent. Waits for each export to finish, and leaves the
 * shared exporter's shutdown to the app, so closing an agent doesn't cancel an export in flight.
 */
class WaitingSpanExporter(
    private val delegate: SpanExporter,
    private val tokens: ZerobusTokenCache,
) : SpanExporter {
    override fun export(spans: Collection<SpanData>): CompletableResultCode {
        // The header supplier doesn't wait for a token request, so this wait covers the whole export.
        val result = delegate.export(spans).join(30, TimeUnit.SECONDS)
        if (result.isSuccess) return CompletableResultCode.ofSuccess()
        // FailedExportException is internal to OpenTelemetry Java. Check this line when you change its version.
        val status = (result.failureThrowable as? FailedExportException.HttpExportException)?.response?.statusCode
        if (status == 401 || status == 403) tokens.tokenRejected()
        return CompletableResultCode.ofFailure()
    }

    override fun flush(): CompletableResultCode = delegate.flush()

    override fun shutdown(): CompletableResultCode = CompletableResultCode.ofSuccess()
}
