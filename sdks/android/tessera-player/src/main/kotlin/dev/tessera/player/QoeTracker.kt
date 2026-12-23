package dev.tessera.player

/**
 * Running QoE totals for one session: a port of the web player's `QoeTracker` (player/tessera-player.js). The shared
 * spec player/fixtures/beacons.json holds both to the same events, fields and values.
 */
class QoeTracker(val sessionId: String, private val now: () -> Long = System::currentTimeMillis) {
    private var requestedAt: Long? = null
    var startupMs: Long? = null
        private set
    private var playingSince: Long? = null
    private var watchMs = 0L
    private var stalledSince: Long? = null
    var rebufferCount = 0L
        private set
    private var rebufferMs = 0L
    var bitrate: Long? = null
        private set
    var rung: String? = null
        private set
    var bitrateSwitches = 0L
        private set
    var droppedFrames = 0L
    private var error: String? = null
    var cdn: String? = null
        private set
    var p2pBytes = 0L
        private set
    var cdnBytes = 0L
        private set
    var p2pRejected = 0L

    /** Bytes of media that arrived from `source` ("p2p" or "http"). */
    fun delivered(bytes: Long, source: String) {
        if (bytes <= 0) return
        if (source == "p2p") p2pBytes += bytes else cdnBytes += bytes
    }

    /** The viewer pressed play (or autoplay began). */
    fun requested() {
        if (requestedAt == null) requestedAt = now()
    }

    /** Frames are moving. Returns "start" on the first one. */
    fun playing(): String? {
        val t = now()
        stalledSince?.let {
            rebufferMs += t - it
            stalledSince = null
        }
        if (playingSince == null) playingSince = t
        val asked = requestedAt
        if (startupMs == null && asked != null) {
            startupMs = t - asked
            return "start"
        }
        return null
    }

    /** Playback stopped for data after it had started. Returns "rebuffer". */
    fun waiting(): String? {
        if (startupMs == null || stalledSince != null) return null
        pauseClock()
        stalledSince = now()
        rebufferCount += 1
        return "rebuffer"
    }

    fun paused() = pauseClock()

    private fun pauseClock() {
        playingSince?.let {
            watchMs += now() - it
            playingSince = null
        }
    }

    /** A rendition switch (bits/s, rung name such as "720p"). Returns "bitrate". */
    fun switched(bitrate: Long, rung: String?): String? {
        val changed = this.bitrate != null && bitrate != this.bitrate
        this.bitrate = bitrate
        this.rung = rung
        if (changed) {
            bitrateSwitches += 1
            return "bitrate"
        }
        return null
    }

    /** The CDN that served the last segment. Returns "heartbeat" when it changed after startup. */
    fun served(cdn: String?): String? {
        if (cdn.isNullOrEmpty() || cdn == this.cdn) return null
        val switched = this.cdn != null
        this.cdn = cdn
        return if (switched && startupMs != null) "heartbeat" else null
    }

    fun failed(message: String?): String {
        error = message.toString().take(200)
        return "error"
    }

    /** The beacon body for `event` (running totals), keys in the web player's order. */
    fun beacon(event: String, extra: Map<String, Any?> = emptyMap()): Map<String, Any?> {
        val t = now()
        val watch = watchMs + (playingSince?.let { t - it } ?: 0)
        val rebuffer = rebufferMs + (stalledSince?.let { t - it } ?: 0)
        val b = linkedMapOf<String, Any?>(
            "session_id" to sessionId, "event" to event, "watch_ms" to watch, "rebuffer_count" to rebufferCount,
            "rebuffer_ms" to rebuffer, "bitrate_switches" to bitrateSwitches, "dropped_frames" to droppedFrames,
            "player" to PLAYER,
        )
        b.putAll(extra)
        startupMs?.let { b["startup_ms"] = it }
        bitrate?.let { b["bitrate"] = it }
        rung?.let { b["rung"] = it }
        cdn?.let { b["cdn"] = it.take(64) }
        if (event == "error") error?.takeIf { it.isNotEmpty() }?.let { b["error"] = it }
        if (p2pBytes != 0L || cdnBytes != 0L || p2pRejected != 0L) {
            b["p2p_bytes"] = p2pBytes
            b["cdn_bytes"] = cdnBytes
            b["p2p_rejected"] = p2pRejected
        }
        return b
    }

    companion object {
        const val PLAYER = "tessera-android/0.1"
        /** Heartbeats while a session has started (the web player's `BEACON_EVERY_MS`). */
        const val HEARTBEAT_EVERY_MS = 10_000L
    }
}

/** What the player posts: the tracker's totals plus its format and viewer id (the web player's `beaconBody`). */
fun beaconBody(qoe: QoeTracker, event: String, format: String, viewerId: String?, extra: Map<String, Any?> = emptyMap()): Map<String, Any?> {
    val ctx = linkedMapOf<String, Any?>("format" to format)
    if (!viewerId.isNullOrEmpty()) ctx["viewer_id"] = viewerId.take(128)
    ctx.putAll(extra)
    return qoe.beacon(event, ctx)
}

/** A minimal JSON writer for beacon bodies (flat maps of strings and numbers), so the pure code needs no Android. */
object Json {
    fun encode(value: Any?): String = StringBuilder().also { write(it, value) }.toString()

    private fun write(sb: StringBuilder, v: Any?) {
        when (v) {
            null -> sb.append("null")
            is String -> string(sb, v)
            is Boolean -> sb.append(v)
            is Double -> sb.append(if (v.isFinite()) (if (v == Math.floor(v) && Math.abs(v) < 1e15) v.toLong().toString() else v.toString()) else "null")
            is Float -> write(sb, v.toDouble())
            is Number -> sb.append(v.toLong())
            is Map<*, *> -> {
                sb.append('{')
                v.entries.forEachIndexed { i, (k, x) ->
                    if (i > 0) sb.append(',')
                    string(sb, k.toString())
                    sb.append(':')
                    write(sb, x)
                }
                sb.append('}')
            }
            is Iterable<*> -> {
                sb.append('[')
                v.forEachIndexed { i, x ->
                    if (i > 0) sb.append(',')
                    write(sb, x)
                }
                sb.append(']')
            }
            else -> string(sb, v.toString())
        }
    }

    private fun string(sb: StringBuilder, s: String) {
        sb.append('"')
        for (c in s) {
            when (c) {
                '"' -> sb.append("\\\"")
                '\\' -> sb.append("\\\\")
                '\n' -> sb.append("\\n")
                '\r' -> sb.append("\\r")
                '\t' -> sb.append("\\t")
                else -> if (c < ' ' || c == '\u2028' || c == '\u2029') sb.append("\\u%04x".format(c.code)) else sb.append(c)
            }
        }
        sb.append('"')
    }
}
