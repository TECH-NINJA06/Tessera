package dev.tessera.player

import android.content.Context
import android.os.Handler
import android.os.Looper
import androidx.annotation.OptIn
import androidx.media3.common.C
import androidx.media3.common.Format
import androidx.media3.common.MediaItem
import androidx.media3.common.MimeTypes
import androidx.media3.common.PlaybackException
import androidx.media3.common.Player
import androidx.media3.common.TrackSelectionOverride
import androidx.media3.common.Tracks
import androidx.media3.common.util.UnstableApi
import androidx.media3.common.util.Util
import androidx.media3.datasource.DataSource
import androidx.media3.datasource.DefaultDataSource
import androidx.media3.datasource.DefaultHttpDataSource
import androidx.media3.datasource.HttpDataSource
import androidx.media3.exoplayer.DecoderReuseEvaluation
import androidx.media3.exoplayer.ExoPlayer
import androidx.media3.exoplayer.analytics.AnalyticsListener
import androidx.media3.exoplayer.source.DefaultMediaSourceFactory
import androidx.media3.exoplayer.source.LoadEventInfo
import androidx.media3.exoplayer.source.MediaLoadData
import androidx.media3.exoplayer.upstream.CmcdConfiguration
import java.net.URLEncoder
import java.security.SecureRandom
import java.util.concurrent.Executors

/**
 * A thin wrapper over Media3 ExoPlayer for one Tessera playback ID: viewer tokens with refresh, QoE beacons matching
 * the web player's, CMCD on every request, offline playback of downloads and an opt-in P2P proxy hook.
 * Create, use and release it on the main thread; attach [player] to a `PlayerView`.
 */
@OptIn(UnstableApi::class)
class TesseraPlayer(context: Context, private val config: Config) {
    enum class StreamFormat(internal val ext: String, internal val mime: String, internal val beacon: String) {
        HLS("m3u8", MimeTypes.APPLICATION_M3U8, "hls"),
        DASH("mpd", MimeTypes.APPLICATION_MPD, "dash"),
    }

    class Config @JvmOverloads constructor(
        val playbackId: String,
        /** The playback edge, e.g. `https://play.example.com`. */
        edge: String,
        /** The viewer token for signed playback IDs. */
        val token: String? = null,
        val format: StreamFormat = StreamFormat.HLS,
        /** A pseudonymous viewer id for QoE (the edge hashes it with the tenant id). */
        val viewerId: String? = null,
        /** Fresh tokens on 401/403 and before expiry (the web player's `token-url`). */
        val tokenProvider: TokenProvider? = null,
        val beacons: Boolean = true,
        /** P2P delivery through a local proxy; used only when [p2pConsent] says yes. */
        val p2pProxy: P2pProxy? = null,
        val p2pConsent: P2pConsent = P2pConsent { false },
        /** Play a completed, unexpired download of this playback ID from the device when there is one. */
        val downloads: TesseraDownloads? = null,
        val listener: Listener? = null,
    ) {
        val edge: String = edge.trimEnd('/')
    }

    /** The app's P2P consent (default off); an exception counts as no. */
    fun interface P2pConsent {
        fun granted(): Boolean
    }

    interface Listener {
        fun onError(message: String, cause: Exception?) {}
        fun onTokenRefreshed(token: String) {}
    }

    private val app = context.applicationContext
    private val main = Handler(Looper.getMainLooper())
    private val io = Executors.newSingleThreadExecutor()
    private val http: HttpDataSource.Factory = DefaultHttpDataSource.Factory().setUserAgent(USER_AGENT_PREFIX + Util.getUserAgent(app, "TesseraPlayer"))

    val sessionId = newSessionId()
    private val qoe = QoeTracker(sessionId)
    private val tokens = TokenRefreshPolicy()
    private val health = DecodeHealth()
    var beaconSender: BeaconSender = HttpBeaconSender(USER_AGENT_PREFIX + Util.getUserAgent(app, "TesseraPlayer"))

    /** The newest viewer token (refreshes replace it); [load] uses it. */
    @Volatile
    var token: String? = config.token
        private set
    private var loadedToken: String? = null
    private var offline = false
    private var p2pActive = false
    private var ended = false
    private var released = false
    private var family: String? = null
    private var inputRange: String? = null
    private var avoidAv1 = false

    private val cmcd = CmcdConfiguration.Factory { _ ->
        CmcdConfiguration(sessionId, config.playbackId, object : CmcdConfiguration.RequestConfig {}, CmcdConfiguration.MODE_QUERY_PARAMETER)
    }

    val player: ExoPlayer = ExoPlayer.Builder(app).build()

    private val events = object : Player.Listener, AnalyticsListener {
        override fun onPlayWhenReadyChanged(playWhenReady: Boolean, reason: Int) {
            if (playWhenReady) qoe.requested()
        }

        override fun onIsPlayingChanged(isPlaying: Boolean) {
            if (isPlaying) {
                ended = false
                track(qoe.playing())
            } else if (!player.playWhenReady || player.playbackSuppressionReason != Player.PLAYBACK_SUPPRESSION_REASON_NONE) {
                // Paused by the viewer, or by the system (e.g. lost audio focus): not watch time.
                qoe.paused()
            }
        }

        override fun onPlaybackStateChanged(playbackState: Int) {
            if (playbackState == Player.STATE_BUFFERING && player.playWhenReady) track(qoe.waiting())
            if (playbackState == Player.STATE_ENDED) {
                qoe.paused()
                send("end")
                ended = true
            }
        }

        override fun onPlayerError(error: PlaybackException) = onFatal(error)

        override fun onTracksChanged(tracks: Tracks) {
            if (avoidAv1) excludeAv1()
        }

        override fun onDownstreamFormatChanged(eventTime: AnalyticsListener.EventTime, mediaLoadData: MediaLoadData) {
            val f = mediaLoadData.trackFormat ?: return
            if (f.height == Format.NO_VALUE || f.height <= 0) return
            family = familyOf(f)
            val bitrate = if (f.peakBitrate != Format.NO_VALUE) f.peakBitrate else f.bitrate
            if (bitrate == Format.NO_VALUE) return
            track(qoe.switched(bitrate.toLong(), Media.rungLabel(family, rangeOf(f) ?: inputRange ?: "SDR", f.height)))
        }

        override fun onVideoInputFormatChanged(eventTime: AnalyticsListener.EventTime, format: Format, decoderReuseEvaluation: DecoderReuseEvaluation?) {
            inputRange = rangeOf(format)
        }

        override fun onLoadCompleted(eventTime: AnalyticsListener.EventTime, loadEventInfo: LoadEventInfo, mediaLoadData: MediaLoadData) {
            // Downloads play from the device; with P2P on, the proxy reports both sources.
            if (mediaLoadData.dataType != C.DATA_TYPE_MEDIA || offline || p2pActive) return
            track(qoe.served(Media.cdnOf(loadEventInfo.uri.toString(), config.edge)))
            qoe.delivered(loadEventInfo.bytesLoaded, "http")
        }

        override fun onDroppedVideoFrames(eventTime: AnalyticsListener.EventTime, droppedFrames: Int, elapsedMs: Long) {
            qoe.droppedFrames += droppedFrames
        }
    }

    private val heartbeat = object : Runnable {
        override fun run() {
            main.postDelayed(this, QoeTracker.HEARTBEAT_EVERY_MS)
            if (qoe.startupMs == null) return
            sampleDecodeHealth()
            send("heartbeat", mapOf("position_s" to Math.round(player.currentPosition / 1000.0)))
        }
    }

    private val proactiveRefresh = Runnable { if (tokens.begin()) fetchToken() }

    init {
        player.addListener(events)
        player.addAnalyticsListener(events)
        main.postDelayed(heartbeat, QoeTracker.HEARTBEAT_EVERY_MS)
    }

    /** The manifest URL with the current token (the web player's `url()`). */
    fun manifestUrl(): String = manifestUrl(config.edge, config.playbackId, config.format, token)

    /** Load (or reload, keeping the session) at `positionMs`; C.TIME_UNSET starts at the default position. */
    @JvmOverloads
    fun load(positionMs: Long = C.TIME_UNSET) {
        stopP2p()
        val download = config.downloads?.offlineMediaItem(config.playbackId)
        offline = download != null
        val remote = manifestUrl()
        var uri = remote
        if (!offline && config.p2pProxy != null && runCatching { config.p2pConsent.granted() }.getOrDefault(false)) {
            config.p2pProxy.start(remote, p2pListener)?.let {
                uri = it
                p2pActive = true
            }
        }
        val item = download ?: MediaItem.Builder().setUri(uri).setMimeType(config.format.mime).setMediaId(config.playbackId).build()
        val sources: DataSource.Factory = if (offline) config.downloads!!.playbackDataSourceFactory() else DefaultDataSource.Factory(app, http)
        val source = DefaultMediaSourceFactory(sources).setCmcdConfigurationFactory(cmcd).createMediaSource(item)
        loadedToken = token
        if (positionMs == C.TIME_UNSET) player.setMediaSource(source, true) else player.setMediaSource(source, positionMs)
        player.prepare()
        scheduleRefresh()
    }

    fun play() = player.play()

    fun pause() = player.pause()

    /** Sends the session's `end` beacon and frees the player. */
    fun release() {
        if (released) return
        released = true
        if (!ended) {
            qoe.paused()
            send("end")
        }
        main.removeCallbacks(heartbeat)
        main.removeCallbacks(proactiveRefresh)
        stopP2p()
        player.release()
        io.shutdown()
        beaconSender.close()
    }

    private fun onFatal(error: PlaybackException) {
        val status = (error.cause as? HttpDataSource.InvalidResponseCodeException)?.responseCode
        if ((status == 401 || status == 403) && config.tokenProvider != null && !offline) {
            when (tokens.onAuthFailure(System.currentTimeMillis(), newerToken = token != loadedToken)) {
                TokenRefreshPolicy.Decision.REFRESH -> fetchToken()
                TokenRefreshPolicy.Decision.RELOAD -> reload()
                TokenRefreshPolicy.Decision.WAIT -> Unit
                TokenRefreshPolicy.Decision.GIVE_UP -> fail("${error.errorCodeName} ($status)", error)
            }
            return
        }
        fail(if (status != null) "${error.errorCodeName} ($status)" else error.errorCodeName, error)
    }

    private fun fetchToken() {
        val provider = config.tokenProvider ?: return
        io.execute {
            val r = runCatching { provider.fetchToken() }
            main.post {
                if (released) return@post
                val waiting = tokens.reloadPending
                val reload = tokens.completed(System.currentTimeMillis(), r.isSuccess)
                r.onSuccess {
                    token = it
                    config.listener?.onTokenRefreshed(it)
                    scheduleRefresh()
                }
                if (reload) {
                    reload()
                } else if (waiting) {
                    val e = r.exceptionOrNull()
                    fail("token refresh: ${e?.message ?: "failed"}", e as? Exception)
                }
            }
        }
    }

    private fun reload() {
        val at = player.currentPosition
        val playing = player.playWhenReady
        load(at)
        if (playing) player.play()
    }

    private fun scheduleRefresh() {
        main.removeCallbacks(proactiveRefresh)
        if (config.tokenProvider == null) return
        val delay = tokens.refreshDelayMs(token, System.currentTimeMillis()) ?: return
        main.postDelayed(proactiveRefresh, delay)
    }

    private fun fail(message: String, cause: Exception?) {
        track(qoe.failed(message))
        config.listener?.onError(message, cause)
    }

    private fun sampleDecodeHealth() {
        val c = player.videoDecoderCounters ?: return
        c.ensureUpdated()
        val total = (c.renderedOutputBufferCount + c.droppedBufferCount + c.skippedOutputBufferCount).toLong()
        if (health.sample(total, c.droppedBufferCount.toLong()) == "fallback" && family == "av1" && !avoidAv1) {
            avoidAv1 = true
            excludeAv1()
        }
    }

    /** EC-M09: AV1 decodes poorly here; keep the session on the largest group of other video tracks. */
    private fun excludeAv1() {
        val pick = player.currentTracks.groups.filter { it.type == C.TRACK_TYPE_VIDEO }.mapNotNull { g ->
            val keep = (0 until g.length).filter { g.isTrackSupported(it) && familyOf(g.getTrackFormat(it)) != "av1" }
            if (keep.isEmpty()) null else g to keep
        }.maxByOrNull { it.second.size } ?: return
        val params = player.trackSelectionParameters
        if (params.overrides.containsKey(pick.first.mediaTrackGroup)) return
        player.trackSelectionParameters = params.buildUpon().setOverrideForType(TrackSelectionOverride(pick.first.mediaTrackGroup, pick.second)).build()
    }

    private val p2pListener = object : P2pProxy.Listener {
        override fun onDelivered(url: String, bytes: Long, fromPeer: Boolean) {
            main.post {
                track(qoe.served(Media.cdnOf(url, config.edge)))
                qoe.delivered(bytes, if (fromPeer) "p2p" else "http")
            }
        }

        override fun onRejected(url: String) {
            main.post { qoe.p2pRejected += 1 }
        }
    }

    private fun stopP2p() {
        if (p2pActive) config.p2pProxy?.stop()
        p2pActive = false
    }

    private fun track(event: String?) {
        if (event != null) send(event)
    }

    private fun send(event: String, extra: Map<String, Any?> = emptyMap()) {
        if (!config.beacons || config.playbackId.isEmpty()) return
        val body = Json.encode(beaconBody(qoe, event, config.format.beacon, config.viewerId, extra))
        beaconSender.send("${config.edge}/${config.playbackId}/beacon", body)
    }

    companion object {
        private const val USER_AGENT_PREFIX = "tessera-android/0.1 "

        @JvmStatic
        fun manifestUrl(edge: String, playbackId: String, format: StreamFormat, token: String?): String {
            val q = if (token.isNullOrEmpty()) "" else "?token=" + URLEncoder.encode(token, "UTF-8")
            return "${edge.trimEnd('/')}/$playbackId.${format.ext}$q"
        }

        /** 24 hex characters, as the web player's session ids. */
        fun newSessionId(): String = ByteArray(12).also { SecureRandom().nextBytes(it) }.joinToString("") { "%02x".format(it) }

        internal fun familyOf(f: Format): String = when {
            f.codecs != null -> Media.codecFamily(f.codecs)
            f.sampleMimeType == MimeTypes.VIDEO_AV1 -> "av1"
            f.sampleMimeType == MimeTypes.VIDEO_H265 -> "hevc"
            else -> "h264"
        }

        internal fun rangeOf(f: Format): String? {
            val transfer = f.colorInfo?.colorTransfer ?: return null
            return when {
                transfer == C.COLOR_TRANSFER_ST2084 -> "PQ"
                transfer == C.COLOR_TRANSFER_HLG -> "HLG"
                transfer == Format.NO_VALUE -> null
                else -> "SDR"
            }
        }
    }
}
