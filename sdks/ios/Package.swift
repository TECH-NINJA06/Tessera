// swift-tools-version:5.9
import PackageDescription

let package = Package(
    name: "TesseraPlayer",
    // macOS only so `swift test` can run the pure logic (beacons, tokens, download state) on a Mac.
    platforms: [.iOS(.v15), .macOS(.v12)],
    products: [
        .library(name: "TesseraPlayer", targets: ["TesseraPlayer"]),
    ],
    targets: [
        .target(name: "TesseraPlayer", resources: [.copy("PrivacyInfo.xcprivacy")]),
        .testTarget(name: "TesseraPlayerTests", dependencies: ["TesseraPlayer"]),
    ]
)
