import AVFoundation
import Foundation

/// A thin wrapper over AVPlayer for one Tessera playback ID: viewer tokens with refresh, QoE beacons matching the web
/// player's, session CMCD, offline playback of downloads and an opt-in P2P proxy hook. Use it on the main queue and
/// show `player` in an `AVPlayerViewController` or SwiftUI `VideoPlayer`.
///
/// Token refresh swaps the URL rather than using `AVAssetResourceLoaderDelegate`: only the master playlist carries the
/// viewer token (the edge rewrites child URLs with derived tokens), so on 401/403 the player reloads the item with a new
/// token at the same position. A resource loader would force a custom URL scheme and break AirPlay and offline assets.
public final class TesseraPlayer: NSObject {
    public struct Configuration {
        public var playbackId: String
        /// The playback edge, e.g. `https://play.example.com`.
        public var edge: URL
        /// The viewer token for signed playback IDs.
        public var token: String?
        /// A pseudonymous viewer id for QoE (the edge hashes it with the tenant id).
        public var viewerId: String?
        /// Fresh tokens on 401/403 and before expiry (the web player's `token-url`).
        public var tokenProvider: TokenProvider?
        public var beacons = true
        /// P2P delivery through a local proxy; used only when `p2pConsent` returns true.
        public var p2pProxy: P2PProxy?
        public var p2pConsent: () -> Bool = { false }
        #if os(iOS)
        /// Play a completed, unexpired download of this playback ID from the device when there is one.
        public var downloads: TesseraDownloads?
        #endif

        public init(playbackId: String, edge: URL, token: String? = nil, viewerId: String? = nil, tokenProvider: TokenProvider? = nil) {
            self.playbackId = playbackId
            self.edge = edge
            self.token = token
            self.viewerId = viewerId
            self.tokenProvider = tokenProvider
        }
    }

    public let player = AVPlayer()
    public let sessionId: String
    /// The newest viewer token (refreshes replace it); `load` uses it.
    public private(set) var token: String?
    public var beaconSender: BeaconSender = HTTPBeaconSender()
    public var onError: ((String) -> Void)?
    public var onTokenRefreshed: ((String) -> Void)?

    private let config: Configuration
    private let qoe: QoeTracker
    private let policy = TokenRefreshPolicy()
    private var loadedToken: String?
    private var variants: [MasterVariant] = []
    private var playerObservers: [NSKeyValueObservation] = []
    private var itemObservers: [NSKeyValueObservation] = []
    private var notes: [NSObjectProtocol] = []
    private var heartbeatTimer: Timer?
    private var refreshTimer: Timer?
    private var offline = false
    private var p2pActive = false
    private var ended = false
    private var invalidated = false
    private var bytesSeen: Int64 = 0
    private var droppedBefore: Int64 = 0

    public init(configuration: Configuration) {
        config = configuration
        token = configuration.token
        sessionId = TesseraPlayer.newSessionId()
        qoe = QoeTracker(sessionId: sessionId)
        super.init()
        playerObservers.append(player.observe(\.timeControlStatus, options: [.new]) { [weak self] _, _ in
            DispatchQueue.main.async { self?.timeControlChanged() }
        })
        heartbeatTimer = Timer.scheduledTimer(withTimeInterval: Double(QoeTracker.heartbeatEveryMs) / 1000, repeats: true) { [weak self] _ in
            self?.heartbeat()
        }
    }

    deinit {
        invalidate()
    }

    /// Load (or reload, keeping the session) at `time`; nil starts at the beginning.
    public func load(at time: CMTime? = nil) {
        stopP2P()
        removeItemObservers()
        droppedBefore += droppedInItem()
        bytesSeen = 0
        var asset: AVURLAsset?
        #if os(iOS)
        asset = config.downloads?.offlineAsset(config.playbackId)
        #endif
        offline = asset != nil
        if asset == nil {
            var url = TesseraPlayer.manifestURL(edge: config.edge, playbackId: config.playbackId, token: token, cmcd: cmcd())
            if let proxy = config.p2pProxy, config.p2pConsent(), let local = proxy.start(manifestURL: url, listener: self) {
                url = local
                p2pActive = true
            }
            fetchVariants(url)
            asset = AVURLAsset(url: url)
        }
        let item = AVPlayerItem(asset: asset!)
        loadedToken = token
        player.replaceCurrentItem(with: item)
        watch(item)
        if let t = time, t.isValid { player.seek(to: t, toleranceBefore: .zero, toleranceAfter: .zero) }
        scheduleRefresh()
    }

    public func play() {
        qoe.requested()
        player.play()
    }

    public func pause() {
        player.pause()
    }

    /// Sends the session's `end` beacon and stops the player; call it when the screen closes.
    public func invalidate() {
        guard !invalidated else { return }
        invalidated = true
        if !ended {
            qoe.paused()
            send("end")
        }
        heartbeatTimer?.invalidate()
        refreshTimer?.invalidate()
        stopP2P()
        removeItemObservers()
        playerObservers.forEach { $0.invalidate() }
        playerObservers = []
        player.replaceCurrentItem(with: nil)
    }

    // MARK: Events

    private func timeControlChanged() {
        switch player.timeControlStatus {
        case .playing:
            qoe.requested()
            ended = false
            track(qoe.playing())
        case .waitingToPlayAtSpecifiedRate:
            qoe.requested()
            if player.reasonForWaitingToPlay == .toMinimizeStalls { track(qoe.waiting()) }
        case .paused:
            qoe.paused()
        @unknown default:
            break
        }
    }

    private func watch(_ item: AVPlayerItem) {
        let nc = NotificationCenter.default
        notes.append(nc.addObserver(forName: .AVPlayerItemNewAccessLogEntry, object: item, queue: .main) { [weak self] _ in
            self?.accessLogChanged(item)
        })
        notes.append(nc.addObserver(forName: .AVPlayerItemNewErrorLogEntry, object: item, queue: .main) { [weak self] _ in
            guard let self = self, item === self.player.currentItem, let e = item.errorLog()?.events.last else { return }
            if e.errorStatusCode == 401 || e.errorStatusCode == 403 { self.authFailure(status: e.errorStatusCode) }
        })
        notes.append(nc.addObserver(forName: .AVPlayerItemDidPlayToEndTime, object: item, queue: .main) { [weak self] _ in
            guard let self = self else { return }
            self.qoe.paused()
            self.send("end")
            self.ended = true
        })
        notes.append(nc.addObserver(forName: .AVPlayerItemFailedToPlayToEndTime, object: item, queue: .main) { [weak self] n in
            let e = n.userInfo?[AVPlayerItemFailedToPlayToEndTimeErrorKey] as? NSError
            self?.fail(e.map { "\($0.domain) \($0.code)" } ?? "failed to play to end")
        })
        itemObservers.append(item.observe(\.status, options: [.new]) { [weak self] item, _ in
            DispatchQueue.main.async { self?.itemStatusChanged(item) }
        })
    }

    private func removeItemObservers() {
        notes.forEach { NotificationCenter.default.removeObserver($0) }
        notes = []
        itemObservers.forEach { $0.invalidate() }
        itemObservers = []
    }

    private func itemStatusChanged(_ item: AVPlayerItem) {
        guard item === player.currentItem, item.status == .failed else { return }
        let status = item.errorLog()?.events.last?.errorStatusCode ?? 0
        if status == 401 || status == 403 { return authFailure(status: status) }
        let e = item.error as NSError?
        fail(e.map { "\($0.domain) \($0.code)" } ?? "AVPlayerItem failed")
    }

    private func accessLogChanged(_ item: AVPlayerItem) {
        guard item === player.currentItem, let events = item.accessLog()?.events, let e = events.last else { return }
        // Downloads play from the device; with P2P on, the proxy reports both sources.
        if !offline && !p2pActive, let uri = e.uri { track(qoe.served(Media.cdnOf(uri, edge: config.edge.absoluteString))) }
        if e.indicatedBitrate > 0 {
            let bitrate = Int64(e.indicatedBitrate)
            track(qoe.switched(bitrate: bitrate, rung: rung(bitrate: bitrate, uri: e.uri)))
        }
        countTotals(events)
    }

    /// The rung of the variant AVPlayer chose: from the master playlist when known, else from the playlist URL.
    private func rung(bitrate: Int64, uri: String?) -> String? {
        if let v = variants.first(where: { $0.bandwidth == bitrate }) {
            return Media.rungLabel(family: Media.codecFamily(v.codecs), range: v.range, height: v.height)
        }
        return uri.flatMap(Media.rungOfPlaylist)
    }

    private func countTotals(_ events: [AVPlayerItemAccessLogEvent]) {
        qoe.droppedFrames = droppedBefore + events.reduce(0) { $0 + Int64(max(0, $1.numberOfDroppedVideoFrames)) }
        let bytes = events.reduce(Int64(0)) { $0 + max(0, $1.numberOfBytesTransferred) }
        if bytes > bytesSeen && !offline && !p2pActive { qoe.delivered(bytes - bytesSeen, source: "http") }
        bytesSeen = max(bytesSeen, bytes)
    }

    private func droppedInItem() -> Int64 {
        (player.currentItem?.accessLog()?.events ?? []).reduce(0) { $0 + Int64(max(0, $1.numberOfDroppedVideoFrames)) }
    }

    private func heartbeat() {
        guard qoe.startupMs != nil, !invalidated else { return }
        countTotals(player.currentItem?.accessLog()?.events ?? [])
        let s = player.currentTime().seconds
        send("heartbeat", extra: ["position_s": s.isFinite ? Int64(s.rounded()) : 0])
    }

    // MARK: Tokens

    private func authFailure(status: Int) {
        guard config.tokenProvider != nil, !offline else { return fail("HTTP \(status)") }
        switch policy.onAuthFailure(nowMs: TesseraPlayer.nowMs(), newerToken: token != loadedToken) {
        case .refresh: fetchToken()
        case .reload: reload()
        case .wait: break
        case .giveUp: fail("HTTP \(status)")
        }
    }

    private func fetchToken() {
        guard let provider = config.tokenProvider else { return }
        provider { [weak self] result in
            DispatchQueue.main.async {
                guard let self = self, !self.invalidated else { return }
                let waiting = self.policy.reloadPending
                var ok = false
                if case .success = result { ok = true }
                let reload = self.policy.completed(nowMs: TesseraPlayer.nowMs(), ok: ok)
                switch result {
                case .success(let t):
                    self.token = t
                    self.onTokenRefreshed?(t)
                    self.scheduleRefresh()
                case .failure(let e):
                    if waiting { self.fail("token refresh: \(e.localizedDescription)") }
                }
                if reload { self.reload() }
            }
        }
    }

    private func reload() {
        let at = player.currentTime()
        let playing = player.timeControlStatus != .paused
        load(at: at)
        if playing { player.play() }
    }

    private func scheduleRefresh() {
        refreshTimer?.invalidate()
        guard config.tokenProvider != nil, let ms = policy.refreshDelayMs(token, nowMs: TesseraPlayer.nowMs()) else { return }
        refreshTimer = Timer.scheduledTimer(withTimeInterval: Double(ms) / 1000, repeats: false) { [weak self] _ in
            guard let self = self, self.policy.begin() else { return }
            self.fetchToken()
        }
    }

    // MARK: Beacons

    private func fail(_ message: String) {
        track(qoe.failed(message))
        onError?(message)
    }

    private func track(_ event: String?) {
        if let e = event { send(e) }
    }

    private func send(_ event: String, extra: [String: Any] = [:]) {
        guard config.beacons, !config.playbackId.isEmpty else { return }
        let body = beaconBody(qoe, event, format: "hls", viewerId: config.viewerId, extra: extra)
        guard let data = try? JSONSerialization.data(withJSONObject: body) else { return }
        beaconSender.send(config.edge.appendingPathComponent(config.playbackId).appendingPathComponent("beacon"), body: data)
    }

    /// The master playlist's variants, to name the rung AVPlayer picks (AVPlayer reports only its bitrate).
    private func fetchVariants(_ url: URL) {
        URLSession.shared.dataTask(with: url) { [weak self] data, _, _ in
            guard let data = data, let text = String(data: data, encoding: .utf8) else { return }
            let v = Media.parseMasterVariants(text)
            DispatchQueue.main.async { self?.variants = v }
        }.resume()
    }

    private func stopP2P() {
        if p2pActive { config.p2pProxy?.stop() }
        p2pActive = false
    }

    /// Session-level CMCD (CTA-5004) on the master request; AVPlayer offers no public hook for per-segment keys.
    private func cmcd() -> String {
        "cid=\"\(config.playbackId)\",sf=h,sid=\"\(sessionId)\",st=v"
    }

    // MARK: Helpers

    /// The manifest URL with a token (the web player's `url()`).
    public static func manifestURL(edge: URL, playbackId: String, token: String?, cmcd: String? = nil) -> URL {
        var q: [String] = []
        if let t = token, !t.isEmpty { q.append("token=" + escape(t)) }
        if let c = cmcd { q.append("CMCD=" + escape(c)) }
        let base = edge.absoluteString.hasSuffix("/") ? String(edge.absoluteString.dropLast()) : edge.absoluteString
        return URL(string: "\(base)/\(playbackId).m3u8" + (q.isEmpty ? "" : "?" + q.joined(separator: "&")))!
    }

    private static func escape(_ s: String) -> String {
        var allowed = CharacterSet.alphanumerics
        allowed.insert(charactersIn: "-._~")
        return s.addingPercentEncoding(withAllowedCharacters: allowed) ?? s
    }

    /// 24 hex characters, as the web player's session ids.
    public static func newSessionId() -> String {
        (0..<12).map { _ in String(format: "%02x", UInt8.random(in: 0...255)) }.joined()
    }

    static func nowMs() -> Int64 {
        Int64(Date().timeIntervalSince1970 * 1000)
    }
}

extension TesseraPlayer: P2PProxyListener {
    public func delivered(url: URL, bytes: Int64, fromPeer: Bool) {
        DispatchQueue.main.async {
            self.track(self.qoe.served(Media.cdnOf(url.absoluteString, edge: self.config.edge.absoluteString)))
            self.qoe.delivered(bytes, source: fromPeer ? "p2p" : "http")
        }
    }

    public func rejected(url: URL) {
        DispatchQueue.main.async { self.qoe.p2pRejected += 1 }
    }
}
