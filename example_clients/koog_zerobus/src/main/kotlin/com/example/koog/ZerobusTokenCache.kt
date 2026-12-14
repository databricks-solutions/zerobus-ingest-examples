package com.example.koog

import com.databricks.zerobus.OAuthToken
import com.databricks.zerobus.ZerobusException
import com.databricks.zerobus.ZerobusSdk
import org.slf4j.LoggerFactory
import java.time.Duration
import java.time.Instant

/** Caches the table-scoped token from ZerobusSdk.getToken and gets a new one before it expires. */
class ZerobusTokenCache(
    private val workspaceUrl: String,
    private val tableName: String,
    private val clientId: String,
    private val clientSecret: String,
    private val workspaceId: String,
    private val refreshBefore: Duration = Duration.ofMinutes(5),
) {
    private val log = LoggerFactory.getLogger(ZerobusTokenCache::class.java)
    private var token: OAuthToken? = null

    @Synchronized
    fun accessToken(): String {
        val cached = token
        if (cached == null || Instant.now().isAfter(refreshAt(cached))) {
            try {
                val fresh = ZerobusSdk.getToken(workspaceUrl, tableName, clientId, clientSecret, workspaceId)
                token = fresh
                log.info(
                    "Fetched a Zerobus Ingest token; expires at {}, refresh after {}",
                    fresh.expiresAt.orElse(null), refreshAt(fresh),
                )
            } catch (e: ZerobusException) {
                if (cached == null || !Instant.now().isBefore(cached.expiresAt.orElse(Instant.EPOCH))) {
                    // No usable token: this export request fails and its spans are dropped.
                    log.error("Zerobus Ingest token request failed; this export's spans are dropped: {}", e.message)
                    throw IllegalStateException("Zerobus Ingest token request failed", e)
                }
                // Keep the cached token until it expires. The next export tries the refresh again.
                log.warn("Zerobus Ingest token refresh failed; using the cached token until it expires: {}", e.message)
            }
        }
        return token!!.accessToken
    }

    private fun refreshAt(t: OAuthToken): Instant =
        // No reported lifetime: get a new token on the next call.
        t.expiresAt.map { it.minus(refreshBefore) }.orElse(Instant.EPOCH)
}
