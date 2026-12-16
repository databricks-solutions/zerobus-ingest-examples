package com.example.koog

import com.databricks.zerobus.OAuthToken
import com.databricks.zerobus.ZerobusSdk
import org.slf4j.LoggerFactory
import java.time.Duration
import java.time.Instant
import java.util.concurrent.Executors
import java.util.concurrent.ScheduledFuture
import java.util.concurrent.TimeUnit

/**
 * Caches the table-scoped token from ZerobusSdk.getToken. Token requests run on the cache's own thread,
 * so the header supplier never waits for one.
 */
class ZerobusTokenCache(
    private val workspaceUrl: String,
    private val tableName: String,
    private val clientId: String,
    private val clientSecret: String,
    private val workspaceId: String,
    private val refreshBefore: Duration = Duration.ofMinutes(5),
    private val retryAfter: Duration = Duration.ofSeconds(30),
) : AutoCloseable {
    private val log = LoggerFactory.getLogger(ZerobusTokenCache::class.java)
    private val refresher = Executors.newSingleThreadScheduledExecutor { Thread(it, "zerobus-token").apply { isDaemon = true } }
    @Volatile private var token: OAuthToken? = null

    // Used only on the refresher thread.
    private var lastRequest = Instant.EPOCH
    private var next: ScheduledFuture<*>? = null

    init {
        // Get the first token before any agent runs.
        refresher.submit(Runnable { refresh() }).get()
    }

    /** Returns the cached token. Throws, so that the export fails, when no unexpired token is cached. */
    fun accessToken(): String {
        val cached = token
        if (cached == null || cached.expiresAt.map { !Instant.now().isBefore(it) }.orElse(false)) {
            log.error("No valid Zerobus Ingest token; this export's spans are dropped")
            throw IllegalStateException("No valid Zerobus Ingest token")
        }
        return cached.accessToken
    }

    /** Gets a new token after Zerobus Ingest rejects one, no sooner than retryAfter after the last token request. */
    fun tokenRejected() = refresher.execute { schedule(Duration.between(Instant.now(), lastRequest.plus(retryAfter))) }

    private fun refresh() {
        lastRequest = Instant.now()
        try {
            val fresh = ZerobusSdk.getToken(workspaceUrl, tableName, clientId, clientSecret, workspaceId)
            token = fresh
            // No reported lifetime: get a new token after retryAfter.
            val refreshAt = fresh.expiresAt.map { it.minus(refreshBefore) }.orElse(Instant.EPOCH)
            log.info("Fetched a Zerobus Ingest token; expires at {}, refresh after {}", fresh.expiresAt.orElse(null), refreshAt)
            schedule(maxOf(Duration.between(Instant.now(), refreshAt), retryAfter))
        } catch (e: Exception) {
            // Exports keep using the cached token until it expires.
            log.warn("Zerobus Ingest token request failed; trying again in {} seconds: {}", retryAfter.seconds, e.message)
            schedule(retryAfter)
        }
    }

    private fun schedule(delay: Duration) {
        next?.cancel(false)
        next = refresher.schedule(Runnable { refresh() }, maxOf(delay, Duration.ZERO).toMillis(), TimeUnit.MILLISECONDS)
    }

    override fun close() {
        refresher.shutdownNow()
    }
}
