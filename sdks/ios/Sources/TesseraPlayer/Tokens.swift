import Foundation

/// Supplies a fresh viewer token (your backend mints it for the signed-in viewer); call the completion on any queue.
public typealias TokenProvider = (@escaping (Result<String, Error>) -> Void) -> Void

public enum TokenProviders {
    /// GETs `url` and reads `{"token": "..."}`, as the web player does with `token-url`.
    public static func url(_ url: URL, session: URLSession = .shared) -> TokenProvider {
        return { done in
            session.dataTask(with: url) { data, response, error in
                if let error = error { return done(.failure(error)) }
                let status = (response as? HTTPURLResponse)?.statusCode ?? 0
                guard (200..<300).contains(status), let data = data,
                      let json = try? JSONSerialization.jsonObject(with: data) as? [String: Any],
                      let token = json["token"] as? String else {
                    return done(.failure(URLError(.badServerResponse)))
                }
                done(.success(token))
            }.resume()
        }
    }
}

/// Reads the `exp` claim of a Tessera viewer token (a compact JWS); the signature is the edge's business.
public enum ViewerToken {
    /// Expiry in unix seconds, or nil if `token` is not a JWS with a numeric `exp`.
    public static func expiry(_ token: String?) -> Int64? {
        guard let parts = token?.split(separator: ".", omittingEmptySubsequences: false), parts.count == 3 else { return nil }
        var b64 = parts[1].replacingOccurrences(of: "-", with: "+").replacingOccurrences(of: "_", with: "/")
        while b64.count % 4 != 0 { b64 += "=" }
        guard let data = Data(base64Encoded: b64),
              let json = try? JSONSerialization.jsonObject(with: data) as? [String: Any],
              let exp = json["exp"] as? NSNumber else { return nil }
        return exp.int64Value
    }
}

/// When to refresh viewer tokens; the same rules as the Android SDK's `TokenRefreshPolicy`. Proactive: fetch a new one
/// `leadMs` before expiry so the next reload has one. Reactive (as the web player): on HTTP 401/403 reload with a fresh
/// token once; another auth failure soon after that reload means the new token is refused too.
public final class TokenRefreshPolicy {
    public enum Decision: Equatable {
        /// Fetch a token, then reload.
        case refresh
        /// A newer token is already in hand: reload with it now.
        case reload
        /// A fetch is running; `completed` says to reload when it lands.
        case wait
        /// The last reload's token was refused too: report the error.
        case giveUp
    }

    public let leadMs: Int64
    public let minDelayMs: Int64
    public let giveUpWithinMs: Int64
    private var inFlight = false
    private var reloadWhenDone = false
    private var lastReloadAt: Int64?

    public init(leadMs: Int64 = 60_000, minDelayMs: Int64 = 5_000, giveUpWithinMs: Int64 = 10_000) {
        self.leadMs = leadMs
        self.minDelayMs = minDelayMs
        self.giveUpWithinMs = giveUpWithinMs
    }

    /// Playback is waiting on the running fetch (it failed with 401/403).
    public var reloadPending: Bool { reloadWhenDone }

    /// Milliseconds until a proactive refresh of `token`, or nil when its expiry is unknown (or there is none).
    public func refreshDelayMs(_ token: String?, nowMs: Int64) -> Int64? {
        guard let exp = ViewerToken.expiry(token) else { return nil }
        return max(minDelayMs, exp * 1000 - leadMs - nowMs)
    }

    /// The edge refused a request (401/403); `newerToken`: a token newer than the loaded one is in hand.
    public func onAuthFailure(nowMs: Int64, newerToken: Bool = false) -> Decision {
        if let last = lastReloadAt, nowMs - last < giveUpWithinMs { return .giveUp }
        if inFlight {
            reloadWhenDone = true
            return .wait
        }
        if newerToken {
            lastReloadAt = nowMs
            return .reload
        }
        inFlight = true
        reloadWhenDone = true
        return .refresh
    }

    /// A proactive refresh starts; false if a fetch is already running.
    public func begin() -> Bool {
        if inFlight { return false }
        inFlight = true
        return true
    }

    /// A fetch finished (`ok`: a token arrived). Returns true when the player should reload with it now.
    public func completed(nowMs: Int64, ok: Bool) -> Bool {
        inFlight = false
        let reload = ok && reloadWhenDone
        reloadWhenDone = false
        if reload { lastReloadAt = nowMs }
        return reload
    }
}
