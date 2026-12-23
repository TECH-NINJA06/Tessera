package dev.tessera.player

import org.json.JSONObject
import java.net.HttpURLConnection
import java.net.URL

/**
 * Supplies fresh viewer tokens. Called on a background thread; throw to report failure. Typically your backend mints
 * a short-lived token for the signed-in viewer (the web player's `token-url`).
 */
fun interface TokenProvider {
    @Throws(Exception::class)
    fun fetchToken(): String

    companion object {
        /** GETs `url` and reads `{"token": "..."}`, as the web player does with `token-url`. */
        @JvmStatic
        @JvmOverloads
        fun fromUrl(url: String, headers: Map<String, String> = emptyMap()) = TokenProvider {
            val c = URL(url).openConnection() as HttpURLConnection
            try {
                c.connectTimeout = 10_000
                c.readTimeout = 10_000
                headers.forEach { (k, v) -> c.setRequestProperty(k, v) }
                if (c.responseCode !in 200..299) throw java.io.IOException("token-url: HTTP ${c.responseCode}")
                JSONObject(c.inputStream.bufferedReader().readText()).getString("token")
            } finally {
                c.disconnect()
            }
        }
    }
}

/** Reads the `exp` claim of a Tessera viewer token (a compact JWS); the signature is the edge's business. */
object ViewerToken {
    private val EXP = Regex("\"exp\"\\s*:\\s*(\\d+)")

    /** Expiry in unix seconds, or null if `token` is not a JWS with a numeric `exp`. */
    fun expiry(token: String?): Long? {
        val parts = token?.split('.') ?: return null
        if (parts.size != 3) return null
        val payload = base64Url(parts[1]) ?: return null
        return EXP.find(String(payload, Charsets.UTF_8))?.groupValues?.get(1)?.toLongOrNull()
    }

    private const val ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"

    /** Unpadded base64url (java.util.Base64 needs API 26). */
    internal fun base64Url(s: String): ByteArray? {
        val out = java.io.ByteArrayOutputStream()
        var buf = 0
        var bits = 0
        for (ch in s.trimEnd('=')) {
            val v = ALPHABET.indexOf(ch)
            if (v < 0) return null
            buf = (buf shl 6) or v
            bits += 6
            if (bits >= 8) {
                bits -= 8
                out.write((buf shr bits) and 0xff)
            }
        }
        return out.toByteArray()
    }
}

/**
 * When to refresh viewer tokens. Proactive: fetch a new one `leadMs` before expiry so a reload (seek after a long
 * pause, codec fallback, P2P restart, download resume) has one in hand. Reactive (as the web player): on HTTP 401/403,
 * reload with a fresh token once; another auth failure soon after that reload means the new token is refused too.
 */
class TokenRefreshPolicy(
    val leadMs: Long = 60_000,
    val minDelayMs: Long = 5_000,
    val giveUpWithinMs: Long = 10_000,
) {
    enum class Decision {
        /** Fetch a token, then reload. */
        REFRESH,
        /** A newer token is already in hand: reload with it now. */
        RELOAD,
        /** A fetch is running; [completed] says to reload when it lands. */
        WAIT,
        /** The last reload's token was refused too: report the error. */
        GIVE_UP,
    }

    private var inFlight = false
    private var reloadWhenDone = false
    private var lastReloadAt: Long? = null

    /** Playback is waiting on the running fetch (it failed with 401/403). */
    val reloadPending get() = reloadWhenDone

    /** Milliseconds until a proactive refresh of `token`, or null when its expiry is unknown (or there is none). */
    fun refreshDelayMs(token: String?, nowMs: Long): Long? {
        val exp = ViewerToken.expiry(token) ?: return null
        return maxOf(minDelayMs, exp * 1000 - leadMs - nowMs)
    }

    /** The edge refused a request (401/403); `newerToken`: a token newer than the loaded one is in hand. */
    fun onAuthFailure(nowMs: Long, newerToken: Boolean = false): Decision {
        val last = lastReloadAt
        if (last != null && nowMs - last < giveUpWithinMs) return Decision.GIVE_UP
        if (inFlight) {
            reloadWhenDone = true
            return Decision.WAIT
        }
        if (newerToken) {
            lastReloadAt = nowMs
            return Decision.RELOAD
        }
        inFlight = true
        reloadWhenDone = true
        return Decision.REFRESH
    }

    /** A proactive refresh starts; false if a fetch is already running. */
    fun begin(): Boolean {
        if (inFlight) return false
        inFlight = true
        return true
    }

    /** A fetch finished (`ok`: a token arrived). Returns true when the player should reload with it now. */
    fun completed(nowMs: Long, ok: Boolean): Boolean {
        inFlight = false
        val reload = ok && reloadWhenDone
        reloadWhenDone = false
        if (reload) lastReloadAt = nowMs
        return reload
    }
}
