import Foundation

/// A variant of an HLS master playlist (the web player's `parseMasterVariants`).
public struct MasterVariant: Equatable {
    public var uri: String
    public var bandwidth: Int64
    public var codecs: String
    public var width: Int
    public var height: Int
    public var range: String
}

/// Ports of the web player's pure helpers; player/fixtures/beacons.json checks both.
public enum Media {
    /// The codec family of an HLS CODECS attribute or a DASH codecs string.
    public static func codecFamily(_ codecs: String?) -> String {
        let c = (codecs ?? "").lowercased()
        if c.contains("av01") { return "av1" }
        if c.contains("hvc1") || c.contains("hev1") { return "hevc" }
        return "h264"
    }

    /// Whether an HLS VIDEO-RANGE is HDR: PQ or HLG.
    public static func isHdrRange(_ range: String?) -> Bool {
        range == "PQ" || range == "HLG"
    }

    /// The rung name Tessera gives a height in a codec family and range (QoE beacons).
    public static func rungLabel(family: String?, range: String?, height: Int) -> String {
        if isHdrRange(range) { return "hdr_\(family ?? "null")_\(height)p" }
        return "\(family == "av1" ? "av1_" : "")\(height)p"
    }

    /// The CDN a URL was served by, as beacons report it: the steering pathway (`cdn=`), `edge` for the playback edge
    /// itself, else the host name; nil if the URL does not parse.
    public static func cdnOf(_ url: String, edge: String) -> String? {
        guard let base = URL(string: edge), let u = URL(string: url, relativeTo: base)?.absoluteURL,
              let c = URLComponents(url: u, resolvingAgainstBaseURL: true), c.host != nil else { return nil }
        if let named = c.queryItems?.first(where: { $0.name == "cdn" })?.value, !named.isEmpty { return named }
        return origin(u) == origin(base) ? "edge" : c.host
    }

    private static func origin(_ u: URL) -> String {
        let scheme = (u.scheme ?? "").lowercased()
        let port = u.port ?? (scheme == "https" ? 443 : scheme == "http" ? 80 : -1)
        return "\(scheme)://\((u.host ?? "").lowercased()):\(port)"
    }

    /// The rung of an HLS media playlist URL (`…/hls/720p/media.m3u8`).
    public static func rungOfPlaylist(_ url: String) -> String? {
        guard let path = URL(string: url, relativeTo: URL(string: "https://edge.invalid"))?.path else { return nil }
        let parts = path.split(separator: "/")
        guard parts.count >= 3, parts[parts.count - 1] == "media.m3u8", parts[parts.count - 3] == "hls" else { return nil }
        return String(parts[parts.count - 2])
    }

    private static let attribute = try! NSRegularExpression(pattern: "([A-Z0-9-]+)=(\"[^\"]*\"|[^,]*)")

    /// The variants of an HLS master playlist.
    public static func parseMasterVariants(_ text: String) -> [MasterVariant] {
        let lines = text.components(separatedBy: "\n").map { $0.hasSuffix("\r") ? String($0.dropLast()) : $0 }
        var out: [MasterVariant] = []
        for (i, line) in lines.enumerated() where line.hasPrefix("#EXT-X-STREAM-INF:") {
            let list = String(line.dropFirst(18))
            var attrs: [String: String] = [:]
            let ns = list as NSString
            for m in attribute.matches(in: list, range: NSRange(location: 0, length: ns.length)) {
                var v = ns.substring(with: m.range(at: 2))
                if v.hasPrefix("\"") { v.removeFirst() }
                if v.hasSuffix("\"") { v.removeLast() }
                attrs[ns.substring(with: m.range(at: 1))] = v
            }
            let res = (attrs["RESOLUTION"] ?? "0x0").split(separator: "x").map { Int($0) ?? 0 }
            out.append(MasterVariant(
                uri: i + 1 < lines.count ? lines[i + 1].trimmingCharacters(in: .whitespaces) : "",
                bandwidth: Int64(attrs["BANDWIDTH"] ?? "0") ?? 0,
                codecs: attrs["CODECS"] ?? "",
                width: res.first ?? 0,
                height: res.count > 1 ? res[1] : 0,
                range: attrs["VIDEO-RANGE"] ?? "SDR"
            ))
        }
        return out
    }
}
