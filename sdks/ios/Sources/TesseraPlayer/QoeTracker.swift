import Foundation

/// Running QoE totals for one session: a port of the web player's `QoeTracker` (player/tessera-player.js). The shared
/// spec player/fixtures/beacons.json holds both to the same events, fields and values.
public final class QoeTracker {
    public static let player = "tessera-ios/0.1"
    /// Heartbeats while a session has started (the web player's `BEACON_EVERY_MS`).
    public static let heartbeatEveryMs: Int64 = 10_000

    public let sessionId: String
    private let now: () -> Int64
    private var requestedAt: Int64?
    public private(set) var startupMs: Int64?
    private var playingSince: Int64?
    private var watchMs: Int64 = 0
    private var stalledSince: Int64?
    public private(set) var rebufferCount: Int64 = 0
    private var rebufferMs: Int64 = 0
    public private(set) var bitrate: Int64?
    public private(set) var rung: String?
    public private(set) var bitrateSwitches: Int64 = 0
    public var droppedFrames: Int64 = 0
    private var error: String?
    public private(set) var cdn: String?
    public private(set) var p2pBytes: Int64 = 0
    public private(set) var cdnBytes: Int64 = 0
    public var p2pRejected: Int64 = 0

    public init(sessionId: String, now: @escaping () -> Int64 = { Int64(Date().timeIntervalSince1970 * 1000) }) {
        self.sessionId = sessionId
        self.now = now
    }

    /// Bytes of media that arrived from `source` ("p2p" or "http").
    public func delivered(_ bytes: Int64, source: String) {
        guard bytes > 0 else { return }
        if source == "p2p" { p2pBytes += bytes } else { cdnBytes += bytes }
    }

    /// The viewer pressed play (or autoplay began).
    public func requested() {
        if requestedAt == nil { requestedAt = now() }
    }

    /// Frames are moving. Returns "start" on the first one.
    @discardableResult
    public func playing() -> String? {
        let t = now()
        if let s = stalledSince {
            rebufferMs += t - s
            stalledSince = nil
        }
        if playingSince == nil { playingSince = t }
        if startupMs == nil, let asked = requestedAt {
            startupMs = t - asked
            return "start"
        }
        return nil
    }

    /// Playback stopped for data after it had started. Returns "rebuffer".
    @discardableResult
    public func waiting() -> String? {
        guard startupMs != nil, stalledSince == nil else { return nil }
        pauseClock()
        stalledSince = now()
        rebufferCount += 1
        return "rebuffer"
    }

    public func paused() {
        pauseClock()
    }

    private func pauseClock() {
        if let p = playingSince {
            watchMs += now() - p
            playingSince = nil
        }
    }

    /// A rendition switch (bits/s, rung name such as "720p"). Returns "bitrate".
    @discardableResult
    public func switched(bitrate: Int64, rung: String?) -> String? {
        let changed = self.bitrate != nil && bitrate != self.bitrate
        self.bitrate = bitrate
        self.rung = rung
        if changed {
            bitrateSwitches += 1
            return "bitrate"
        }
        return nil
    }

    /// The CDN that served the last segment. Returns "heartbeat" when it changed after startup.
    @discardableResult
    public func served(_ cdn: String?) -> String? {
        guard let cdn = cdn, !cdn.isEmpty, cdn != self.cdn else { return nil }
        let switched = self.cdn != nil
        self.cdn = cdn
        return switched && startupMs != nil ? "heartbeat" : nil
    }

    @discardableResult
    public func failed(_ message: String) -> String {
        error = jsPrefix(message, 200)
        return "error"
    }

    /// The beacon body for `event` (running totals).
    public func beacon(_ event: String, extra: [String: Any] = [:]) -> [String: Any] {
        let t = now()
        let watch = watchMs + (playingSince.map { t - $0 } ?? 0)
        let rebuffer = rebufferMs + (stalledSince.map { t - $0 } ?? 0)
        var b: [String: Any] = [
            "session_id": sessionId, "event": event, "watch_ms": watch, "rebuffer_count": rebufferCount,
            "rebuffer_ms": rebuffer, "bitrate_switches": bitrateSwitches, "dropped_frames": droppedFrames,
            "player": QoeTracker.player,
        ]
        b.merge(extra) { _, new in new }
        if let s = startupMs { b["startup_ms"] = s }
        if let r = bitrate { b["bitrate"] = r }
        if let r = rung { b["rung"] = r }
        if let c = cdn { b["cdn"] = jsPrefix(c, 64) }
        if event == "error", let e = error, !e.isEmpty { b["error"] = e }
        if p2pBytes != 0 || cdnBytes != 0 || p2pRejected != 0 {
            b["p2p_bytes"] = p2pBytes
            b["cdn_bytes"] = cdnBytes
            b["p2p_rejected"] = p2pRejected
        }
        return b
    }
}

/// What the player posts: the tracker's totals plus its format and viewer id (the web player's `beaconBody`).
public func beaconBody(_ qoe: QoeTracker, _ event: String, format: String, viewerId: String?, extra: [String: Any] = [:]) -> [String: Any] {
    var ctx: [String: Any] = ["format": format]
    if let v = viewerId, !v.isEmpty { ctx["viewer_id"] = jsPrefix(v, 128) }
    ctx.merge(extra) { _, new in new }
    return qoe.beacon(event, extra: ctx)
}

/// JavaScript's `s.slice(0, n)`: the first `n` UTF-16 code units.
func jsPrefix(_ s: String, _ n: Int) -> String {
    let u = s.utf16
    guard u.count > n else { return s }
    return String(u.prefix(n)) ?? String(s.prefix(n))
}
