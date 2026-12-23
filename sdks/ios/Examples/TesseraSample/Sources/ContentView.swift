import AVKit
import SwiftUI
import TesseraPlayer

/// One screen: a playback ID, play it (from a download when there is one), download it for offline viewing.
struct ContentView: View {
    @AppStorage("playbackId") private var playbackId = ""
    @AppStorage("edge") private var edge = Bundle.main.object(forInfoDictionaryKey: "TesseraDefaultEdge") as? String ?? ""
    @State private var token = ""
    @State private var tessera: TesseraPlayer?
    @State private var status = "Enter a playback ID and press Play."

    var body: some View {
        VStack(spacing: 8) {
            VideoPlayer(player: tessera?.player)
                .aspectRatio(16 / 9, contentMode: .fit)
                .background(Color.black)
            TextField("Playback ID", text: $playbackId)
            TextField("Edge URL", text: $edge).keyboardType(.URL)
            TextField("Viewer token (signed playback IDs)", text: $token)
            HStack {
                Button("Play", action: play)
                Spacer()
                Button("Download", action: download)
                Spacer()
                Button("Remove download") { TesseraDownloads.shared.remove(playbackId) }
            }
            Text(status).font(.footnote).frame(maxWidth: .infinity, alignment: .leading)
            Spacer()
        }
        .textFieldStyle(.roundedBorder)
        .autocorrectionDisabled()
        .textInputAutocapitalization(.never)
        .padding()
        .onAppear {
            TesseraDownloads.shared.onChange = { r in
                status = r.needsToken ? "Download failed; press Download again with a fresh token"
                    : "\(r.title): \(r.state.rawValue) \(Int(r.percent))%"
            }
        }
        .onDisappear { tessera?.invalidate() }
    }

    private var edgeURL: URL? { URL(string: edge.trimmingCharacters(in: .whitespaces)) }
    private var viewerToken: String? { token.isEmpty ? nil : token }

    private func play() {
        guard let edge = edgeURL, !playbackId.isEmpty else { return }
        tessera?.invalidate()
        var config = TesseraPlayer.Configuration(playbackId: playbackId, edge: edge, token: viewerToken)
        if let s = Bundle.main.object(forInfoDictionaryKey: "TesseraTokenURL") as? String, let url = URL(string: s), !s.isEmpty {
            config.tokenProvider = TokenProviders.url(url)
        }
        config.downloads = TesseraDownloads.shared
        let p = TesseraPlayer(configuration: config)
        p.onError = { status = $0 }
        p.load()
        p.play()
        tessera = p
        status = "Playing \(playbackId)"
    }

    private func download() {
        guard let edge = edgeURL, !playbackId.isEmpty else { return }
        let downloads = TesseraDownloads.shared
        if downloads.store.get(playbackId)?.needsToken == true {
            downloads.resume(edge: edge, playbackId: playbackId, token: viewerToken)
        } else {
            downloads.download(edge: edge, playbackId: playbackId, token: viewerToken, title: playbackId,
                               expiresAt: Date().addingTimeInterval(30 * 86_400))
        }
    }
}
