package dev.tessera.player

import androidx.annotation.OptIn
import androidx.media3.common.util.UnstableApi
import androidx.media3.exoplayer.offline.Download
import java.net.URI
import java.net.URLDecoder
import java.net.URLEncoder

enum class DownloadStatus { QUEUED, DOWNLOADING, PAUSED, COMPLETED, FAILED, REMOVING, EXPIRED }

/** What the app stores with a download (Media3's `DownloadRequest.data`). */
data class DownloadMeta(
    val playbackId: String,
    val title: String,
    val format: String,
    val createdAtMs: Long,
    /** The app's offline window (e.g. a rental period); null keeps the download until removed. */
    val expiresAtMs: Long?,
) {
    fun encode(): ByteArray = listOf(
        "playback_id" to playbackId, "title" to title, "format" to format,
        "created_at_ms" to createdAtMs.toString(), "expires_at_ms" to (expiresAtMs?.toString() ?: ""),
    ).joinToString("&") { (k, v) -> "$k=${URLEncoder.encode(v, "UTF-8")}" }.toByteArray(Charsets.UTF_8)

    companion object {
        fun decode(data: ByteArray?): DownloadMeta? {
            if (data == null || data.isEmpty()) return null
            val m = String(data, Charsets.UTF_8).split('&').mapNotNull {
                val i = it.indexOf('=')
                if (i < 0) null else it.substring(0, i) to URLDecoder.decode(it.substring(i + 1), "UTF-8")
            }.toMap()
            return DownloadMeta(
                playbackId = m["playback_id"]?.ifEmpty { null } ?: return null,
                title = m["title"].orEmpty(),
                format = m["format"]?.ifEmpty { null } ?: "hls",
                createdAtMs = m["created_at_ms"]?.toLongOrNull() ?: 0,
                expiresAtMs = m["expires_at_ms"]?.toLongOrNull(),
            )
        }
    }
}

/** A download as the app sees it. */
data class DownloadInfo(
    val playbackId: String,
    val title: String,
    val status: DownloadStatus,
    /** 0-100, or null while unknown. */
    val percent: Float?,
    val bytes: Long,
    val expiresAtMs: Long?,
) {
    /** Resume it with [TesseraDownloads.resume] and a fresh viewer token (the stored one has likely expired). */
    val needsToken get() = status == DownloadStatus.FAILED
}

/**
 * Pure rules for offline downloads. Tokens never become part of cache keys, so a download resumed with a fresh token
 * reuses the segments already on the device, and offline playback needs no token at all.
 */
@OptIn(UnstableApi::class)
object OfflinePolicy {
    fun status(state: Int, stopReason: Int, expiresAtMs: Long?, nowMs: Long): DownloadStatus {
        if (state == Download.STATE_COMPLETED && expiresAtMs != null && nowMs >= expiresAtMs) return DownloadStatus.EXPIRED
        return when (state) {
            Download.STATE_QUEUED, Download.STATE_RESTARTING -> DownloadStatus.QUEUED
            Download.STATE_DOWNLOADING -> DownloadStatus.DOWNLOADING
            Download.STATE_STOPPED -> if (stopReason == STOP_REASON_PAUSED) DownloadStatus.PAUSED else DownloadStatus.QUEUED
            Download.STATE_COMPLETED -> DownloadStatus.COMPLETED
            Download.STATE_FAILED -> DownloadStatus.FAILED
            else -> DownloadStatus.REMOVING
        }
    }

    fun info(playbackId: String, state: Int, stopReason: Int, percent: Float, bytes: Long, data: ByteArray?, nowMs: Long): DownloadInfo {
        val meta = DownloadMeta.decode(data)
        return DownloadInfo(
            playbackId = playbackId,
            title = meta?.title.orEmpty(),
            status = status(state, stopReason, meta?.expiresAtMs, nowMs),
            percent = percent.takeIf { it >= 0 },
            bytes = bytes,
            expiresAtMs = meta?.expiresAtMs,
        )
    }

    /** The cache key of a media or manifest URL: host and path; the query only carries tokens, CMCD and the CDN pathway. */
    fun cacheKey(url: String): String = try {
        val u = URI(url)
        if (u.host == null) url.substringBefore('?') else "${u.host.lowercase()}${u.rawPath}"
    } catch (_: Exception) {
        url.substringBefore('?')
    }

    /** Whether a cache key is one of this playback ID's playlists, which carry the edge's time-limited derived tokens. */
    fun isManifestKey(key: String, playbackId: String): Boolean {
        val path = key.substringAfter('/', "")
        val first = path.substringBefore('/')
        val inPlayback = first == playbackId || first.substringBeforeLast('.') == playbackId
        return inPlayback && (key.endsWith(".m3u8") || key.endsWith(".mpd"))
    }

    /** The `stopReason` [TesseraDownloads.pause] sets. */
    const val STOP_REASON_PAUSED = 1
}
