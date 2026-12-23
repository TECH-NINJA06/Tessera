package dev.tessera.player

import androidx.media3.exoplayer.offline.Download
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test

class DownloadStateTest {
    private val day = 86_400_000L

    @Test
    fun mapsMedia3States() {
        val s = { state: Int, stop: Int -> OfflinePolicy.status(state, stop, null, 0) }
        assertEquals(DownloadStatus.QUEUED, s(Download.STATE_QUEUED, 0))
        assertEquals(DownloadStatus.QUEUED, s(Download.STATE_RESTARTING, 0))
        assertEquals(DownloadStatus.DOWNLOADING, s(Download.STATE_DOWNLOADING, 0))
        assertEquals(DownloadStatus.PAUSED, s(Download.STATE_STOPPED, OfflinePolicy.STOP_REASON_PAUSED))
        assertEquals("stopped for another reason (e.g. requirements)", DownloadStatus.QUEUED, s(Download.STATE_STOPPED, 7))
        assertEquals(DownloadStatus.COMPLETED, s(Download.STATE_COMPLETED, 0))
        assertEquals(DownloadStatus.FAILED, s(Download.STATE_FAILED, 0))
        assertEquals(DownloadStatus.REMOVING, s(Download.STATE_REMOVING, 0))
    }

    @Test
    fun offlineWindowExpires() {
        val meta = DownloadMeta("PID", "Title & more = fun", "hls", 0, 30 * day)
        val live = OfflinePolicy.info("PID", Download.STATE_COMPLETED, 0, 100f, 5_000, meta.encode(), 29 * day)
        assertEquals(DownloadStatus.COMPLETED, live.status)
        assertEquals("Title & more = fun", live.title)
        assertEquals(DownloadStatus.EXPIRED, OfflinePolicy.info("PID", Download.STATE_COMPLETED, 0, 100f, 5_000, meta.encode(), 30 * day).status)
        assertEquals("only finished downloads expire", DownloadStatus.DOWNLOADING, OfflinePolicy.status(Download.STATE_DOWNLOADING, 0, 30 * day, 31 * day))
        val forever = DownloadMeta("PID", "", "dash", 0, null)
        assertEquals(DownloadStatus.COMPLETED, OfflinePolicy.status(Download.STATE_COMPLETED, 0, forever.expiresAtMs, Long.MAX_VALUE))
    }

    @Test
    fun metaRoundTrips() {
        val meta = DownloadMeta("PID", "Über \u2603 &=?", "dash", 1_700_000_000_000, 42)
        assertEquals(meta, DownloadMeta.decode(meta.encode()))
        assertEquals(null, DownloadMeta.decode(null)?.playbackId)
        assertNull(DownloadMeta.decode("title=x".toByteArray()))
    }

    @Test
    fun failedDownloadsAskForAToken() {
        val failed = OfflinePolicy.info("PID", Download.STATE_FAILED, 0, 40f, 1_000, null, 0)
        assertTrue(failed.needsToken)
        assertEquals(40f, failed.percent)
        val unknown = OfflinePolicy.info("PID", Download.STATE_QUEUED, 0, -1f, 0, null, 0)
        assertFalse(unknown.needsToken)
        assertNull("C.PERCENTAGE_UNSET", unknown.percent)
    }

    @Test
    fun cacheKeysHoldNoTokens() {
        val a = OfflinePolicy.cacheKey("https://edge.example/PID/cmaf/720p/seg_00001.m4s?t=REV.123.mac&CMCD=sid%3D%22x%22")
        val b = OfflinePolicy.cacheKey("https://edge.example/PID/cmaf/720p/seg_00001.m4s?t=REV.999.other")
        assertEquals("edge.example/PID/cmaf/720p/seg_00001.m4s", a)
        assertEquals("a fresh token reuses what is on the device", a, b)
        assertEquals("edge.example/PID.m3u8", OfflinePolicy.cacheKey("https://Edge.Example/PID.m3u8?token=VIEWER"))
        assertFalse(OfflinePolicy.cacheKey("https://edge.example/PID.m3u8?token=SECRET").contains("SECRET"))
    }

    @Test
    fun findsThePlaylistsToRefetch() {
        assertTrue(OfflinePolicy.isManifestKey("edge.example/PID.m3u8", "PID"))
        assertTrue(OfflinePolicy.isManifestKey("edge.example/PID/hls/720p/media.m3u8", "PID"))
        assertTrue(OfflinePolicy.isManifestKey("edge.example/PID.mpd", "PID"))
        assertFalse("segments stay", OfflinePolicy.isManifestKey("edge.example/PID/cmaf/720p/seg_00001.m4s", "PID"))
        assertFalse("another playback ID", OfflinePolicy.isManifestKey("edge.example/OTHER/hls/720p/media.m3u8", "PID"))
        assertFalse(OfflinePolicy.isManifestKey("edge.example/PIDX.m3u8", "PID"))
    }
}
