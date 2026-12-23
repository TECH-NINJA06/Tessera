package dev.tessera.player

/**
 * P2P on native (spec: "P2P on native via a local HTTP proxy, opt-in"). An implementation runs a loopback HTTP server
 * that serves the edge's playlists and segments, taking segments from peers when they match the edge's per-rung hash
 * lists (`GET /{playback_id}/p2p`) and from the edge otherwise. The SDK ships the hook only; it is used when
 * [TesseraPlayer.Config.p2pConsent] grants consent.
 */
interface P2pProxy {
    /**
     * Start proxying `manifestUrl` (the edge manifest with the viewer token). Returns the loopback URL the player
     * loads instead, or null to play straight from the edge. Called on the main thread: return quickly.
     */
    fun start(manifestUrl: String, listener: Listener): String?

    /** Stop serving; the player calls it before every reload (a refreshed token restarts the proxy) and on release. */
    fun stop()

    interface Listener {
        /** Media bytes for `url` (the original edge or CDN URL) arrived from a peer or over HTTP. Any thread. */
        fun onDelivered(url: String, bytes: Long, fromPeer: Boolean)

        /** A peer's segment failed its hash check and was fetched over HTTP instead. Any thread. */
        fun onRejected(url: String)
    }
}
