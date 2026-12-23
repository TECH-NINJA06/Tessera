import Foundation
import XCTest
@testable import TesseraPlayer

/// The shared beacon spec (player/fixtures/beacons.json), also asserted by player/test.mjs and the Android tests.
final class BeaconSpecTests: XCTestCase {
    private func spec() throws -> [String: Any] {
        var root = URL(fileURLWithPath: #filePath)
        for _ in 0..<5 { root.deleteLastPathComponent() }
        let data = try Data(contentsOf: root.appendingPathComponent("player/fixtures/beacons.json"))
        return try XCTUnwrap(JSONSerialization.jsonObject(with: data) as? [String: Any])
    }

    func testSessionsMatchTheWebPlayer() throws {
        let spec = try spec()
        let player = try XCTUnwrap((spec["players"] as? [String: String])?["ios"])
        XCTAssertEqual(player, QoeTracker.player)
        XCTAssertEqual((spec["heartbeat_every_ms"] as? NSNumber)?.int64Value, QoeTracker.heartbeatEveryMs)
        var checked = 0
        for s in try XCTUnwrap(spec["sessions"] as? [[String: Any]]) {
            var clock = (s["clock"] as! NSNumber).int64Value
            let q = QoeTracker(sessionId: s["session_id"] as! String) { clock }
            let ctx = s["context"] as! [String: Any]
            let format = ctx["format"] as! String
            let viewer = ctx["viewer_id"] as? String
            for (i, step) in (s["steps"] as! [[String: Any]]).enumerated() {
                let at = "\(s["name"]!), step \(i)"
                clock += (step["wait"] as? NSNumber)?.int64Value ?? 0
                let args = step["args"] as? [Any] ?? []
                if let method = step["do"] as? String {
                    var event: String?
                    switch method {
                    case "requested": q.requested()
                    case "playing": event = q.playing()
                    case "waiting": event = q.waiting()
                    case "paused": q.paused()
                    case "switched": event = q.switched(bitrate: (args[0] as! NSNumber).int64Value, rung: args[1] as? String)
                    case "served": event = q.served(args[0] as? String)
                    case "failed": event = q.failed(args[0] as! String)
                    case "delivered": q.delivered((args[0] as! NSNumber).int64Value, source: args[1] as! String)
                    default: XCTFail("unknown step \(method)")
                    }
                    XCTAssertEqual(event, step["emits"] as? String, at)
                    if let e = event {
                        try assertBody(at, step["body"], beaconBody(q, e, format: format, viewerId: viewer), player)
                        checked += 1
                    }
                } else if let counter = step["set"] as? String {
                    let v = (step["value"] as! NSNumber).int64Value
                    if counter == "dropped_frames" { q.droppedFrames = v } else { q.p2pRejected = v }
                } else if let e = step["send"] as? String {
                    let extra = step["extra"] as? [String: Any] ?? [:]
                    try assertBody(at, step["body"], beaconBody(q, e, format: format, viewerId: viewer, extra: extra), player)
                    checked += 1
                }
            }
        }
        XCTAssertGreaterThanOrEqual(checked, 15)
    }

    func testHelpersMatchTheWebPlayer() throws {
        let spec = try spec()
        for c in spec["codec_family"] as! [[Any]] {
            XCTAssertEqual(Media.codecFamily(c[0] as? String), c[1] as? String, "\(c[0])")
        }
        for r in spec["rung_label"] as! [[Any]] {
            XCTAssertEqual(Media.rungLabel(family: r[0] as? String, range: r[1] as? String, height: (r[2] as! NSNumber).intValue), r[3] as? String)
        }
        let cdn = spec["cdn_of"] as! [String: Any]
        for c in cdn["cases"] as! [[Any]] {
            XCTAssertEqual(Media.cdnOf(c[0] as! String, edge: cdn["edge"] as! String), c[1] as? String, "\(c[0])")
        }
        let master = spec["master_variants"] as! [String: Any]
        let want = (master["variants"] as! [[String: Any]]).map {
            MasterVariant(uri: $0["uri"] as! String, bandwidth: ($0["bandwidth"] as! NSNumber).int64Value, codecs: $0["codecs"] as! String,
                          width: ($0["width"] as! NSNumber).intValue, height: ($0["height"] as! NSNumber).intValue, range: $0["range"] as! String)
        }
        XCTAssertEqual(Media.parseMasterVariants(master["text"] as! String), want)
        XCTAssertEqual(Media.rungOfPlaylist("https://cdn-b.example/PID/hls/audio_128k/media.m3u8?t=D&cdn=cdn-b"), "audio_128k")
        XCTAssertNil(Media.rungOfPlaylist("/PID/hls/master.m3u8"))
    }

    /// Field by field, after a trip through JSONSerialization (what goes on the wire).
    private func assertBody(_ at: String, _ expected: Any?, _ actual: [String: Any], _ player: String) throws {
        var want = try XCTUnwrap(expected as? [String: Any], at)
        want["player"] = player
        let wire = try JSONSerialization.data(withJSONObject: actual)
        let got = try XCTUnwrap(JSONSerialization.jsonObject(with: wire) as? [String: Any])
        XCTAssertEqual(Set(want.keys), Set(got.keys), "\(at): fields")
        for (k, v) in want {
            XCTAssertTrue((v as AnyObject).isEqual(got[k]), "\(at): \(k) expected \(v), got \(String(describing: got[k]))")
        }
    }
}
