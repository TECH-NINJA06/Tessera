package dev.tessera.sample

import android.Manifest
import android.app.Activity
import android.os.Build
import android.os.Bundle
import android.widget.Button
import android.widget.EditText
import android.widget.TextView
import androidx.media3.ui.PlayerView
import dev.tessera.player.DownloadStatus
import dev.tessera.player.TesseraDownloads
import dev.tessera.player.TesseraPlayer
import dev.tessera.player.TokenProvider
import java.util.concurrent.TimeUnit

/** One screen: a playback ID, play it (from a download when there is one), download it for offline viewing. */
class MainActivity : Activity() {
    private var tessera: TesseraPlayer? = null
    private lateinit var view: PlayerView
    private lateinit var pid: EditText
    private lateinit var edge: EditText
    private lateinit var token: EditText
    private lateinit var status: TextView
    private val prefs by lazy { getSharedPreferences("sample", MODE_PRIVATE) }
    private val downloads by lazy { TesseraDownloads.get(this) }

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        setContentView(R.layout.activity_main)
        view = findViewById(R.id.player_view)
        pid = findViewById(R.id.playback_id)
        edge = findViewById(R.id.edge)
        token = findViewById(R.id.token)
        status = findViewById(R.id.status)
        pid.setText(prefs.getString("playback_id", ""))
        edge.setText(prefs.getString("edge", BuildConfig.DEFAULT_EDGE))
        findViewById<Button>(R.id.play).setOnClickListener { play() }
        findViewById<Button>(R.id.download).setOnClickListener { download() }
        findViewById<Button>(R.id.remove).setOnClickListener { downloads.remove(pid.text.toString().trim()) }
        downloads.addListener { info ->
            status.text = when (info.status) {
                DownloadStatus.DOWNLOADING -> "Downloading ${info.title}: ${info.percent?.toInt() ?: 0}%"
                DownloadStatus.FAILED -> "Download failed; press Download again with a fresh token"
                else -> "${info.title}: ${info.status.name.lowercase()}"
            }
        }
        if (Build.VERSION.SDK_INT >= 33) requestPermissions(arrayOf(Manifest.permission.POST_NOTIFICATIONS), 1)
    }

    private fun play() {
        val id = pid.text.toString().trim()
        if (id.isEmpty()) return
        prefs.edit().putString("playback_id", id).putString("edge", edge.text.toString().trim()).apply()
        tessera?.release()
        val config = TesseraPlayer.Config(
            playbackId = id,
            edge = edge.text.toString().trim(),
            token = token.text.toString().trim().ifEmpty { null },
            tokenProvider = BuildConfig.TOKEN_URL.takeIf { it.isNotEmpty() }?.let { TokenProvider.fromUrl(it) },
            downloads = downloads,
            listener = object : TesseraPlayer.Listener {
                override fun onError(message: String, cause: Exception?) {
                    status.text = message
                }
            },
        )
        tessera = TesseraPlayer(this, config).also {
            view.player = it.player
            it.load()
            it.play()
        }
        status.text = getString(R.string.app_name)
    }

    private fun download() {
        val id = pid.text.toString().trim()
        if (id.isEmpty()) return
        val edgeUrl = edge.text.toString().trim()
        val viewerToken = token.text.toString().trim().ifEmpty { null }
        // A failed download resumes with the new token; anything else starts (or merges into) a download.
        Thread {
            val failed = downloads.list().any { it.playbackId == id && it.needsToken }
            if (failed) {
                downloads.resume(edgeUrl, id, viewerToken)
                return@Thread
            }
            runOnUiThread {
                downloads.download(edgeUrl, id, viewerToken, title = id, expiresAtMs = System.currentTimeMillis() + TimeUnit.DAYS.toMillis(30)) { e ->
                    status.text = e?.message ?: "Download queued"
                }
            }
        }.start()
    }

    override fun onStop() {
        super.onStop()
        tessera?.pause()
    }

    override fun onDestroy() {
        tessera?.release()
        tessera = null
        super.onDestroy()
    }
}
