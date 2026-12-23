import Foundation

/// P2P on native (spec: "P2P on native via a local HTTP proxy, opt-in"). An implementation runs a loopback HTTP server
/// that serves the edge's playlists and segments, taking segments from peers when they match the edge's per-rung hash
/// lists (`GET /{playback_id}/p2p`) and from the edge otherwise. The SDK ships the hook only; it is used when
/// `TesseraPlayer.Configuration.p2pConsent` grants consent.
public protocol P2PProxy: AnyObject {
    /// Start proxying `manifestURL` (the edge manifest with the viewer token). Returns the loopback URL AVPlayer loads
    /// instead, or nil to play straight from the edge. Called on the main queue: return quickly.
    func start(manifestURL: URL, listener: P2PProxyListener) -> URL?

    /// Stop serving; the player calls it before every reload (a refreshed token restarts the proxy) and on teardown.
    func stop()
}

public protocol P2PProxyListener: AnyObject {
    /// Media bytes for `url` (the original edge or CDN URL) arrived from a peer or over HTTP. Any queue.
    func delivered(url: URL, bytes: Int64, fromPeer: Bool)

    /// A peer's segment failed its hash check and was fetched over HTTP instead. Any queue.
    func rejected(url: URL)
}
