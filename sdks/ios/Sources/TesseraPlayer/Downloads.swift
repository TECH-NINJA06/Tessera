import AVFoundation
import Foundation

public enum DownloadStatus: String, Codable {
    case queued, downloading, paused, completed, failed, removing, expired
}

/// One offline download as the app sees it; persisted by `DownloadStore`.
public struct DownloadRecord: Codable, Equatable {
    public var playbackId: String
    public var title: String
    public var createdAt: Date
    /// The app's offline window (e.g. a rental period); nil keeps the download until removed.
    public var expiresAt: Date?
    public var state: DownloadStatus
    /// 0-100.
    public var percent: Double
    /// Bookmark of the `.movpkg` AVFoundation wrote (set once the download finishes).
    public var bookmark: Data?

    public init(playbackId: String, title: String, createdAt: Date = Date(), expiresAt: Date? = nil) {
        self.playbackId = playbackId
        self.title = title
        self.createdAt = createdAt
        self.expiresAt = expiresAt
        self.state = .queued
        self.percent = 0
    }

    /// The status at `now`: a finished download past its window is expired.
    public func status(at now: Date = Date()) -> DownloadStatus {
        if state == .completed, let e = expiresAt, now >= e { return .expired }
        return state
    }

    /// Resume it with `TesseraDownloads.resume` and a fresh viewer token (the old one has likely expired).
    public var needsToken: Bool { state == .failed }
}

/// Pure transitions of a download, driven by AVAssetDownloadURLSession's delegate callbacks.
public enum DownloadEvents {
    /// Progress from loaded and expected seconds; never moves backwards or past 100 before completion.
    public static func progressed(_ r: DownloadRecord, loadedSeconds: [Double], expectedSeconds: Double) -> DownloadRecord {
        var r = r
        guard expectedSeconds > 0, r.state != .completed else { return r }
        let p = min(99.9, loadedSeconds.reduce(0, +) / expectedSeconds * 100)
        r.percent = max(r.percent, p)
        if r.state == .queued { r.state = .downloading }
        return r
    }

    /// The task ended: `error` nil is success; a cancel is a pause (or removal, which deletes the record).
    public static func finished(_ r: DownloadRecord, error: Error?, bookmark: Data?) -> DownloadRecord {
        var r = r
        if let e = error as NSError? {
            r.state = e.domain == NSURLErrorDomain && e.code == NSURLErrorCancelled ? .paused : .failed
        } else {
            r.state = .completed
            r.percent = 100
            if let b = bookmark { r.bookmark = b }
        }
        return r
    }
}

/// Download records in UserDefaults (the media itself stays where AVFoundation put it).
public final class DownloadStore {
    private let defaults: UserDefaults
    private let key: String

    public init(defaults: UserDefaults = .standard, key: String = "dev.tessera.downloads") {
        self.defaults = defaults
        self.key = key
    }

    public func all() -> [String: DownloadRecord] {
        guard let data = defaults.data(forKey: key) else { return [:] }
        return (try? JSONDecoder().decode([String: DownloadRecord].self, from: data)) ?? [:]
    }

    public func get(_ playbackId: String) -> DownloadRecord? { all()[playbackId] }

    public func put(_ r: DownloadRecord) {
        var m = all()
        m[r.playbackId] = r
        save(m)
    }

    public func remove(_ playbackId: String) {
        var m = all()
        m.removeValue(forKey: playbackId)
        save(m)
    }

    private func save(_ m: [String: DownloadRecord]) {
        if let data = try? JSONEncoder().encode(m) { defaults.set(data, forKey: key) }
    }
}

#if os(iOS)
/// Offline downloads with AVAssetDownloadURLSession (a background session). Media comes from the customer's storage
/// through the edge and stays on this device only. The viewer token starts the download; if it fails later (an expired
/// token on resume), `resume` starts again with a fresh one. Offline playback needs no token.
public final class TesseraDownloads: NSObject, AVAssetDownloadDelegate {
    public static let shared = TesseraDownloads()

    public let store: DownloadStore
    /// Called on the main queue whenever a download changes.
    public var onChange: ((DownloadRecord) -> Void)?
    /// Set from `application(_:handleEventsForBackgroundURLSession:completionHandler:)`.
    public var backgroundCompletionHandler: (() -> Void)?
    private var session: AVAssetDownloadURLSession!
    private var tasks: [String: AVAssetDownloadTask] = [:]

    public init(store: DownloadStore = DownloadStore(), identifier: String = "dev.tessera.downloads") {
        self.store = store
        super.init()
        let config = URLSessionConfiguration.background(withIdentifier: identifier)
        session = AVAssetDownloadURLSession(configuration: config, assetDownloadDelegate: self, delegateQueue: .main)
        session.getAllTasks { all in
            DispatchQueue.main.async {
                for case let t as AVAssetDownloadTask in all { if let id = t.taskDescription { self.tasks[id] = t } }
            }
        }
    }

    /// Download the best variant at or below `maxHeight` (with its audio) of a playback ID.
    public func download(edge: URL, playbackId: String, token: String?, title: String, maxHeight: Int = 720, expiresAt: Date? = nil) {
        let asset = AVURLAsset(url: TesseraPlayer.manifestURL(edge: edge, playbackId: playbackId, token: token))
        let config = AVAssetDownloadConfiguration(asset: asset, title: title)
        config.primaryContentConfiguration.variantQualifiers = [
            AVAssetVariantQualifier(predicate: NSPredicate(format: "videoAttributes.presentationSize.height <= %d", maxHeight)),
        ]
        let task = session.makeAssetDownloadTask(downloadConfiguration: config)
        task.taskDescription = playbackId
        tasks[playbackId] = task
        var r = store.get(playbackId) ?? DownloadRecord(playbackId: playbackId, title: title, expiresAt: expiresAt)
        r.state = .queued
        update(r)
        task.resume()
    }

    /// Start a failed or paused download again with a fresh viewer token.
    public func resume(edge: URL, playbackId: String, token: String?, maxHeight: Int = 720) {
        guard let r = store.get(playbackId) else { return }
        tasks[playbackId]?.cancel()
        download(edge: edge, playbackId: playbackId, token: token, title: r.title, maxHeight: maxHeight, expiresAt: r.expiresAt)
    }

    public func pause(_ playbackId: String) {
        tasks[playbackId]?.cancel()
    }

    /// Cancel and delete a download and its media.
    public func remove(_ playbackId: String) {
        tasks.removeValue(forKey: playbackId)?.cancel()
        if let url = location(store.get(playbackId)) { try? FileManager.default.removeItem(at: url) }
        store.remove(playbackId)
    }

    public func records() -> [DownloadRecord] {
        Array(store.all().values).sorted { $0.createdAt < $1.createdAt }
    }

    /// The asset of a completed, unexpired download, or nil (expired ones are removed).
    public func offlineAsset(_ playbackId: String) -> AVURLAsset? {
        guard let r = store.get(playbackId) else { return nil }
        switch r.status() {
        case .completed:
            return location(r).map { AVURLAsset(url: $0) }
        case .expired:
            remove(playbackId)
            return nil
        default:
            return nil
        }
    }

    private func location(_ r: DownloadRecord?) -> URL? {
        guard let b = r?.bookmark else { return nil }
        var stale = false
        return try? URL(resolvingBookmarkData: b, bookmarkDataIsStale: &stale)
    }

    private func update(_ r: DownloadRecord) {
        store.put(r)
        onChange?(r)
    }

    // MARK: AVAssetDownloadDelegate (delivered on the main queue)

    public func urlSession(_ session: URLSession, assetDownloadTask: AVAssetDownloadTask, didLoad timeRange: CMTimeRange,
                           totalTimeRangesLoaded loadedTimeRanges: [NSValue], timeRangeExpectedToLoad: CMTimeRange) {
        guard let id = assetDownloadTask.taskDescription, let r = store.get(id) else { return }
        let loaded = loadedTimeRanges.map { $0.timeRangeValue.duration.seconds }
        update(DownloadEvents.progressed(r, loadedSeconds: loaded, expectedSeconds: timeRangeExpectedToLoad.duration.seconds))
    }

    public func urlSession(_ session: URLSession, assetDownloadTask: AVAssetDownloadTask, didFinishDownloadingTo location: URL) {
        guard let id = assetDownloadTask.taskDescription, var r = store.get(id) else { return }
        r.bookmark = try? location.bookmarkData()
        store.put(r)
    }

    public func urlSession(_ session: URLSession, task: URLSessionTask, didCompleteWithError error: Error?) {
        guard let id = task.taskDescription, let r = store.get(id) else { return }
        // A task replaced by `resume` reports its cancellation late: ignore it.
        if let current = tasks[id], current !== task { return }
        tasks.removeValue(forKey: id)
        update(DownloadEvents.finished(r, error: error, bookmark: nil))
    }

    public func urlSessionDidFinishEvents(forBackgroundURLSession session: URLSession) {
        DispatchQueue.main.async {
            self.backgroundCompletionHandler?()
            self.backgroundCompletionHandler = nil
        }
    }
}
#endif
