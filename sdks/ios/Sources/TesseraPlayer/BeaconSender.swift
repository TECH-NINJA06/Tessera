import Foundation

/// Posts beacon bodies; replace `TesseraPlayer.beaconSender` to batch, log or test.
public protocol BeaconSender {
    func send(_ url: URL, body: Data)
}

/// POSTs each beacon as text/plain JSON (as the web player's `sendBeacon`); failures are dropped.
public final class HTTPBeaconSender: BeaconSender {
    private let session: URLSession

    public init(session: URLSession = .shared) {
        self.session = session
    }

    public func send(_ url: URL, body: Data) {
        var req = URLRequest(url: url, timeoutInterval: 5)
        req.httpMethod = "POST"
        req.setValue("text/plain", forHTTPHeaderField: "content-type")
        req.httpBody = body
        session.dataTask(with: req).resume()
    }
}
