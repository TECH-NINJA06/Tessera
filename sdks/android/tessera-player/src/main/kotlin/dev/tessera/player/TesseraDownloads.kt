package dev.tessera.player

import android.annotation.SuppressLint
import android.app.Notification
import android.content.Context
import androidx.annotation.OptIn
import androidx.media3.common.MediaItem
import androidx.media3.common.util.UnstableApi
import androidx.media3.common.util.Util
import androidx.media3.database.StandaloneDatabaseProvider
import androidx.media3.datasource.DataSource
import androidx.media3.datasource.DefaultHttpDataSource
import androidx.media3.datasource.cache.CacheDataSource
import androidx.media3.datasource.cache.CacheKeyFactory
import androidx.media3.datasource.cache.NoOpCacheEvictor
import androidx.media3.datasource.cache.SimpleCache
import androidx.media3.exoplayer.DefaultRenderersFactory
import androidx.media3.exoplayer.offline.DefaultDownloadIndex
import androidx.media3.exoplayer.offline.DefaultDownloaderFactory
import androidx.media3.exoplayer.offline.Download
import androidx.media3.exoplayer.offline.DownloadHelper
import androidx.media3.exoplayer.offline.DownloadManager
import androidx.media3.exoplayer.offline.DownloadNotificationHelper
import androidx.media3.exoplayer.offline.DownloadRequest
import androidx.media3.exoplayer.offline.DownloadService
import androidx.media3.exoplayer.scheduler.PlatformScheduler
import androidx.media3.exoplayer.scheduler.Scheduler
import java.io.File
import java.io.IOException
import java.util.concurrent.Executors

/**
 * Offline downloads with Media3's `DownloadManager`. Media comes from the customer's storage through the edge and is
 * kept on this device only (Tessera hosts no media). The viewer token starts the download; segments are cached under
 * token-free keys, so [resume] with a fresh token continues where it stopped, and playback needs no token.
 * One instance per process: [TesseraDownloads.get].
 */
@OptIn(UnstableApi::class)
class TesseraDownloads private constructor(context: Context) {
    private val app = context.applicationContext
    private val database = StandaloneDatabaseProvider(app)
    private val cache = SimpleCache(File(app.getExternalFilesDir(null) ?: app.filesDir, "tessera-downloads"), NoOpCacheEvictor(), database)
    private val http = DefaultHttpDataSource.Factory().setUserAgent("tessera-android/0.1 " + Util.getUserAgent(app, "TesseraPlayer"))
    private val keys = CacheKeyFactory { spec -> spec.key ?: OfflinePolicy.cacheKey(spec.uri.toString()) }
    private val io = Executors.newSingleThreadExecutor()

    private val writing = CacheDataSource.Factory().setCache(cache).setCacheKeyFactory(keys).setUpstreamDataSourceFactory(http)

    val manager = DownloadManager(app, DefaultDownloadIndex(database), DefaultDownloaderFactory(writing, Executors.newFixedThreadPool(2))).apply {
        maxParallelDownloads = 2
    }

    /** Called on the main thread whenever a download changes. */
    fun interface Listener {
        fun onChanged(info: DownloadInfo)
    }

    fun addListener(listener: Listener) {
        manager.addListener(object : DownloadManager.Listener {
            override fun onDownloadChanged(downloadManager: DownloadManager, download: Download, finalException: Exception?) {
                listener.onChanged(info(download))
            }

            override fun onDownloadRemoved(downloadManager: DownloadManager, download: Download) {
                listener.onChanged(info(download).copy(status = DownloadStatus.REMOVING))
            }
        })
    }

    /** Reads downloads from the device, never writing to the cache (for [TesseraPlayer]). */
    fun playbackDataSourceFactory(): DataSource.Factory =
        CacheDataSource.Factory().setCache(cache).setCacheKeyFactory(keys).setUpstreamDataSourceFactory(http).setCacheWriteDataSinkFactory(null)

    /**
     * Download one rendition (the best at or below `maxHeight`, with its audio) of a playback ID. `token` is the
     * viewer token; `expiresAtMs` is the app's offline window. `done` runs on the main thread.
     */
    @JvmOverloads
    fun download(
        edge: String,
        playbackId: String,
        token: String?,
        title: String,
        format: TesseraPlayer.StreamFormat = TesseraPlayer.StreamFormat.HLS,
        maxHeight: Int = 720,
        expiresAtMs: Long? = null,
        done: (Exception?) -> Unit = {},
    ) {
        val item = MediaItem.Builder()
            .setUri(TesseraPlayer.manifestUrl(edge, playbackId, format, token))
            .setMimeType(format.mime)
            .build()
        val params = DownloadHelper.DEFAULT_TRACK_SELECTOR_PARAMETERS.buildUpon()
            .setMaxVideoSize(Int.MAX_VALUE, maxHeight)
            .setForceHighestSupportedBitrate(true)
            .build()
        val helper = DownloadHelper.Factory()
            .setDataSourceFactory(http)
            .setRenderersFactory(DefaultRenderersFactory(app))
            .setTrackSelectionParameters(params)
            .create(item)
        helper.prepare(object : DownloadHelper.Callback {
            override fun onPrepared(helper: DownloadHelper, tracksInfoAvailable: Boolean) {
                try {
                    val meta = DownloadMeta(playbackId, title, format.beacon, System.currentTimeMillis(), expiresAtMs)
                    val request = helper.getDownloadRequest(playbackId, meta.encode())
                    DownloadService.sendAddDownload(app, TesseraDownloadService::class.java, request, false)
                    done(null)
                } catch (e: Exception) {
                    done(e)
                } finally {
                    helper.release()
                }
            }

            override fun onPrepareError(helper: DownloadHelper, e: IOException) {
                helper.release()
                done(e)
            }
        })
    }

    /**
     * Continue a failed or stopped download with a fresh viewer token. The cached playlists carry the edge's old
     * derived tokens, so they are dropped first; segments already on the device are kept.
     */
    fun resume(edge: String, playbackId: String, token: String?) {
        io.execute {
            val d = manager.downloadIndex.getDownload(playbackId) ?: return@execute
            cache.keys.filter { OfflinePolicy.isManifestKey(it, playbackId) }.forEach { cache.removeResource(it) }
            val format = if (d.request.mimeType == TesseraPlayer.StreamFormat.DASH.mime) TesseraPlayer.StreamFormat.DASH else TesseraPlayer.StreamFormat.HLS
            val fresh = DownloadRequest.Builder(playbackId, android.net.Uri.parse(TesseraPlayer.manifestUrl(edge, playbackId, format, token)))
                .setMimeType(d.request.mimeType)
                .setStreamKeys(d.request.streamKeys)
                .setData(d.request.data)
                .build()
            DownloadService.sendAddDownload(app, TesseraDownloadService::class.java, fresh, Download.STOP_REASON_NONE, false)
        }
    }

    fun pause(playbackId: String) =
        DownloadService.sendSetStopReason(app, TesseraDownloadService::class.java, playbackId, OfflinePolicy.STOP_REASON_PAUSED, false)

    fun remove(playbackId: String) = DownloadService.sendRemoveDownload(app, TesseraDownloadService::class.java, playbackId, false)

    /** Every download on the device. Reads the download index: call it off the main thread. */
    fun list(): List<DownloadInfo> = manager.downloadIndex.getDownloads().use { c ->
        buildList { while (c.moveToNext()) add(info(c.download)) }
    }

    /** The media item of a completed, unexpired download, or null (expired ones are removed). */
    fun offlineMediaItem(playbackId: String): MediaItem? {
        val d = manager.downloadIndex.getDownload(playbackId) ?: return null
        return when (info(d).status) {
            DownloadStatus.COMPLETED -> d.request.toMediaItem()
            DownloadStatus.EXPIRED -> {
                remove(playbackId)
                null
            }
            else -> null
        }
    }

    private fun info(d: Download) =
        OfflinePolicy.info(d.request.id, d.state, d.stopReason, d.percentDownloaded, d.bytesDownloaded, d.request.data, System.currentTimeMillis())

    internal fun notification(context: Context, downloads: List<Download>, notMetRequirements: Int): Notification =
        DownloadNotificationHelper(context, CHANNEL_ID)
            .buildProgressNotification(context, android.R.drawable.stat_sys_download, null, null, downloads, notMetRequirements)

    companion object {
        internal const val CHANNEL_ID = "tessera_downloads"

        @SuppressLint("StaticFieldLeak") // holds the application context only
        @Volatile
        private var instance: TesseraDownloads? = null

        @JvmStatic
        fun get(context: Context): TesseraDownloads =
            instance ?: synchronized(this) { instance ?: TesseraDownloads(context).also { instance = it } }
    }
}

/** Runs downloads in a foreground service (declared in the SDK's manifest, type `dataSync`). */
@OptIn(UnstableApi::class)
class TesseraDownloadService : DownloadService(
    FOREGROUND_ID, DEFAULT_FOREGROUND_NOTIFICATION_UPDATE_INTERVAL, TesseraDownloads.CHANNEL_ID, R.string.tessera_download_channel, 0,
) {
    override fun getDownloadManager(): DownloadManager = TesseraDownloads.get(this).manager

    override fun getScheduler(): Scheduler = PlatformScheduler(this, JOB_ID)

    override fun getForegroundNotification(downloads: MutableList<Download>, notMetRequirements: Int): Notification =
        TesseraDownloads.get(this).notification(this, downloads, notMetRequirements)

    private companion object {
        const val FOREGROUND_ID = 0x7e55
        const val JOB_ID = 0x7e55
    }
}
