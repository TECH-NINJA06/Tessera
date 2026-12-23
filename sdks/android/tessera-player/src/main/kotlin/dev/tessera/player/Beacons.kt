package dev.tessera.player

import java.net.HttpURLConnection
import java.net.URL
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors

/** Posts beacon bodies; replace it on [TesseraPlayer.beaconSender] to batch, log or test. */
interface BeaconSender {
    fun send(url: String, body: String)

    /** No more beacons; queued ones may still go out. */
    fun close() {}
}

/** POSTs each beacon as text/plain JSON (as the web player's `sendBeacon`) on one background thread; failures are dropped. */
class HttpBeaconSender(private val userAgent: String) : BeaconSender {
    private val pool: ExecutorService = Executors.newSingleThreadExecutor()

    override fun send(url: String, body: String) {
        if (pool.isShutdown) return
        pool.execute {
            runCatching {
                val c = URL(url).openConnection() as HttpURLConnection
                try {
                    c.requestMethod = "POST"
                    c.connectTimeout = 5_000
                    c.readTimeout = 5_000
                    c.doOutput = true
                    c.setRequestProperty("content-type", "text/plain")
                    c.setRequestProperty("user-agent", userAgent)
                    c.outputStream.use { it.write(body.toByteArray(Charsets.UTF_8)) }
                    c.responseCode
                } finally {
                    c.disconnect()
                }
            }
        }
    }

    override fun close() = pool.shutdown()
}
