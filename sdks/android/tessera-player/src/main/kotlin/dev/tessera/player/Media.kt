package dev.tessera.player

import java.net.URI
import java.net.URLDecoder

/** Ports of the web player's pure helpers; player/fixtures/beacons.json checks both. */
object Media {
    /** The codec family of an HLS CODECS attribute or a DASH codecs string. */
    fun codecFamily(codecs: String?): String {
        val c = (codecs ?: "").lowercase()
        return when {
            "av01" in c -> "av1"
            "hvc1" in c || "hev1" in c -> "hevc"
            else -> "h264"
        }
    }

    /** Whether an HLS VIDEO-RANGE (or DASH transfer) is HDR: PQ or HLG. */
    fun isHdrRange(range: String?) = range == "PQ" || range == "HLG"

    /** The rung name Tessera gives a height in a codec family and range (QoE beacons). */
    fun rungLabel(family: String?, range: String?, height: Int): String =
        if (isHdrRange(range)) "hdr_${family}_${height}p" else "${if (family == "av1") "av1_" else ""}${height}p"

    /**
     * The CDN a media URL was served by, as beacons report it: the steering pathway (`cdn=` in HLS URLs), `edge`
     * for the playback edge itself, else the host name; null if the URL does not parse.
     */
    fun cdnOf(url: String, edge: String): String? {
        val u = try {
            val base = URI(edge)
            (if (base.rawPath.isNullOrEmpty()) URI("$edge/") else base).resolve(URI(url))
        } catch (_: Exception) {
            return null
        }
        query(u.rawQuery, "cdn")?.takeIf { it.isNotEmpty() }?.let { return it }
        return if (origin(u) == origin(URI(edge))) "edge" else u.host
    }

    private fun query(raw: String?, name: String): String? = raw?.split('&')?.firstNotNullOfOrNull { kv ->
        val i = kv.indexOf('=')
        val k = if (i < 0) kv else kv.substring(0, i)
        if (decode(k) == name) decode(if (i < 0) "" else kv.substring(i + 1)) else null
    }

    private fun decode(s: String) = URLDecoder.decode(s, "UTF-8")

    private fun origin(u: URI): String {
        val scheme = u.scheme?.lowercase()
        val port = if (u.port == -1) mapOf("https" to 443, "http" to 80)[scheme] ?: -1 else u.port
        return "$scheme://${u.host?.lowercase()}:$port"
    }

    /** The rung of a segment URL (`…/cmaf/720p/seg_00001.m4s`), as the edge names it; null for other paths. */
    fun segmentRung(url: String): String? {
        val path = try {
            URI(url).path ?: return null
        } catch (_: Exception) {
            return null
        }
        val i = path.indexOf("/cmaf/")
        return if (i < 0) null else path.substring(i + 6).substringBefore('/').ifEmpty { null }
    }
}

/**
 * EC-M09: "Device reports AV1 but decodes poorly". Fed running frame totals; says "fallback" once more than
 * `maxRatio` of the frames in a window of at least `minFrames` were dropped.
 */
class DecodeHealth(private val maxRatio: Double = 0.1, private val minFrames: Long = 120) {
    private var baseTotal = -1L
    private var baseDropped = 0L

    fun sample(totalFrames: Long, droppedFrames: Long): String? {
        if (baseTotal < 0 || totalFrames < baseTotal) {
            baseTotal = totalFrames
            baseDropped = droppedFrames
        }
        val frames = totalFrames - baseTotal
        if (frames < minFrames) return null
        val ratio = (droppedFrames - baseDropped).toDouble() / frames
        baseTotal = totalFrames
        baseDropped = droppedFrames
        return if (ratio > maxRatio) "fallback" else null
    }
}
