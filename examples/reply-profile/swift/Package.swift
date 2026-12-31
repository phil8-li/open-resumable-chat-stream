// swift-tools-version: 6.0
import PackageDescription

let package = Package(
    name: "ReplyProfile",
    platforms: [
        .iOS(.v15),
        .macOS(.v12),
    ],
    products: [
        .library(
            name: "ReplyProfile",
            targets: ["ReplyProfile"]
        ),
    ],
    dependencies: [],
    targets: [
        .target(
            name: "ReplyProfile",
            swiftSettings: [.swiftLanguageMode(.v6)]
        ),
        .executableTarget(
            name: "ReplyProfileExample",
            dependencies: ["ReplyProfile"],
            swiftSettings: [.swiftLanguageMode(.v6)]
        ),
        .testTarget(
            name: "ReplyProfileTests",
            dependencies: ["ReplyProfile"],
            swiftSettings: [.swiftLanguageMode(.v6)]
        ),
    ]
)
