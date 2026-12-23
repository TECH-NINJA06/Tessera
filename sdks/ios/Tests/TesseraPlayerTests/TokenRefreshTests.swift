import Foundation
import XCTest
@testable import TesseraPlayer

final class TokenRefreshTests: XCTestCase {
    /// A JWS shaped like the edge's viewer tokens; the signature is not checked client-side.
    private func jws(_ payload: String) -> String {
        func b64(_ s: String) -> String {
            Data(s.utf8).base64EncodedString().replacingOccurrences(of: "+", with: "-").replacingOccurrences(of: "/", with: "_")
                .replacingOccurrences(of: "=", with: "")
        }
        return "\(b64(#"{"alg":"EdDSA","typ":"JWT","kid":"k1"}"#)).\(b64(payload)).c2ln"
    }

    func testReadsExpiry() {
        XCTAssertEqual(ViewerToken.expiry(jws(#"{"sub":"PID","aud":"v","exp":1800000000}"#)), 1_800_000_000)
        XCTAssertEqual(ViewerToken.expiry(jws(#"{"sub":"PID?>","aud":"v","exp":1800000001}"#)), 1_800_000_001, "base64url alphabet")
        XCTAssertNil(ViewerToken.expiry(jws(#"{"sub":"PID","aud":"v"}"#)))
        XCTAssertNil(ViewerToken.expiry("not-a-token"))
        XCTAssertNil(ViewerToken.expiry(nil))
    }

    func testSchedulesAMinuteBeforeExpiry() {
        let p = TokenRefreshPolicy()
        let now: Int64 = 1_000_000_000_000
        let token = jws(#"{"exp":\#(now / 1000 + 600)}"#)
        XCTAssertEqual(p.refreshDelayMs(token, nowMs: now), 540_000)
        XCTAssertEqual(p.refreshDelayMs(token, nowMs: now + 590_000), 5_000, "close to expiry: soon, not in a hot loop")
        XCTAssertNil(p.refreshDelayMs(nil, nowMs: now), "unsigned playback: nothing to refresh")
    }

    func testRefreshesOnceOnAuthFailure() {
        let p = TokenRefreshPolicy()
        XCTAssertEqual(p.onAuthFailure(nowMs: 0), .refresh)
        XCTAssertEqual(p.onAuthFailure(nowMs: 100), .wait, "one fetch at a time")
        XCTAssertTrue(p.reloadPending)
        XCTAssertTrue(p.completed(nowMs: 500, ok: true), "reload with the new token")
        XCTAssertEqual(p.onAuthFailure(nowMs: 2_000), .giveUp, "the fresh token was refused too")
        XCTAssertEqual(p.onAuthFailure(nowMs: 60_000), .refresh)
        XCTAssertFalse(p.completed(nowMs: 60_500, ok: false), "the fetch failed: report it, no reload")
        XCTAssertEqual(p.onAuthFailure(nowMs: 61_000), .refresh)
    }

    func testProactiveTokensAreUsedWithoutAFetch() {
        let p = TokenRefreshPolicy()
        XCTAssertTrue(p.begin())
        XCTAssertFalse(p.begin(), "already fetching")
        XCTAssertFalse(p.completed(nowMs: 1_000, ok: true), "nothing failed: keep the token for later")
        XCTAssertEqual(p.onAuthFailure(nowMs: 50_000, newerToken: true), .reload)
        XCTAssertEqual(p.onAuthFailure(nowMs: 51_000), .giveUp)
    }

    func testManifestURLCarriesTokenAndCMCD() {
        let edge = URL(string: "https://e.example/")!
        XCTAssertEqual(TesseraPlayer.manifestURL(edge: edge, playbackId: "PID", token: "a.b+c").absoluteString, "https://e.example/PID.m3u8?token=a.b%2Bc")
        XCTAssertEqual(TesseraPlayer.manifestURL(edge: edge, playbackId: "PID", token: nil, cmcd: "sid=\"x\"").absoluteString,
                       "https://e.example/PID.m3u8?CMCD=sid%3D%22x%22")
        let id = TesseraPlayer.newSessionId()
        XCTAssertEqual(id.count, 24)
        XCTAssertTrue(id.allSatisfy { "0123456789abcdef".contains($0) })
    }
}
