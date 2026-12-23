import Foundation
import XCTest
@testable import TesseraPlayer

final class DownloadStateTests: XCTestCase {
    func testProgressAndCompletion() {
        var r = DownloadRecord(playbackId: "PID", title: "Title")
        XCTAssertEqual(r.status(), .queued)
        r = DownloadEvents.progressed(r, loadedSeconds: [30, 15], expectedSeconds: 90)
        XCTAssertEqual(r.state, .downloading)
        XCTAssertEqual(r.percent, 50, accuracy: 0.001)
        r = DownloadEvents.progressed(r, loadedSeconds: [10], expectedSeconds: 90)
        XCTAssertEqual(r.percent, 50, accuracy: 0.001, "never backwards")
        r = DownloadEvents.progressed(r, loadedSeconds: [90], expectedSeconds: 90)
        XCTAssertEqual(r.percent, 99.9, accuracy: 0.001, "100 only once finished")
        r = DownloadEvents.finished(r, error: nil, bookmark: Data([1, 2, 3]))
        XCTAssertEqual(r.status(), .completed)
        XCTAssertEqual(r.percent, 100)
        XCTAssertEqual(r.bookmark, Data([1, 2, 3]))
    }

    func testFailureAsksForATokenAndCancelPauses() {
        let r = DownloadRecord(playbackId: "PID", title: "")
        let failed = DownloadEvents.finished(r, error: URLError(.userAuthenticationRequired), bookmark: nil)
        XCTAssertEqual(failed.state, .failed)
        XCTAssertTrue(failed.needsToken)
        let paused = DownloadEvents.finished(r, error: URLError(.cancelled), bookmark: nil)
        XCTAssertEqual(paused.state, .paused)
        XCTAssertFalse(paused.needsToken)
    }

    func testOfflineWindowExpires() {
        let start = Date(timeIntervalSince1970: 1_700_000_000)
        var r = DownloadRecord(playbackId: "PID", title: "", createdAt: start, expiresAt: start.addingTimeInterval(30 * 86_400))
        r = DownloadEvents.finished(r, error: nil, bookmark: nil)
        XCTAssertEqual(r.status(at: start.addingTimeInterval(29 * 86_400)), .completed)
        XCTAssertEqual(r.status(at: start.addingTimeInterval(30 * 86_400)), .expired)
        var downloading = r
        downloading.state = .downloading
        XCTAssertEqual(downloading.status(at: .distantFuture), .downloading, "only finished downloads expire")
    }

    func testStoreRoundTrips() throws {
        let suite = "dev.tessera.tests.\(UUID().uuidString)"
        let defaults = try XCTUnwrap(UserDefaults(suiteName: suite))
        defer { defaults.removePersistentDomain(forName: suite) }
        let store = DownloadStore(defaults: defaults)
        var r = DownloadRecord(playbackId: "PID", title: "Über ☃", expiresAt: Date(timeIntervalSince1970: 42))
        r.bookmark = Data([9])
        store.put(r)
        store.put(DownloadRecord(playbackId: "OTHER", title: ""))
        XCTAssertEqual(DownloadStore(defaults: defaults).get("PID"), r)
        store.remove("PID")
        XCTAssertNil(store.get("PID"))
        XCTAssertEqual(Array(store.all().keys), ["OTHER"])
    }
}
