#!/usr/bin/env sh
set -eu

SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)

# Use `swift test` when SwiftPM is functional on this host.
if command -v swift >/dev/null 2>&1 && swift build --version >/dev/null 2>&1; then
    cd "$SCRIPT_DIR"
    swift test -c release
    swift run -c release ReplyProfileExample
    exit 0
fi

# Fallback when SwiftPM (`swift-build`) cannot start (for example missing libxml2.so.2 on Linux):
# compile the library, example, and shared test suite directly with `swiftc` in Swift 6 strict mode.
if ! command -v swiftc >/dev/null 2>&1; then
    echo "error: swiftc not found in PATH" >&2
    exit 1
fi

TMP_DIR=$(mktemp -d)
trap 'rm -rf "$TMP_DIR"' EXIT

# 1. Build the ReplyProfile module cleanly with Swift 6 strict concurrency and warnings as errors.
swiftc \
    -swift-version 6 \
    -warnings-as-errors \
    -O \
    -emit-module \
    -emit-library \
    -module-name ReplyProfile \
    -emit-module-path "$TMP_DIR/ReplyProfile.swiftmodule" \
    -o "$TMP_DIR/libReplyProfile.so" \
    "$SCRIPT_DIR"/Sources/ReplyProfile/*.swift

# 2. Build and run the <= 20-line growing-reply example executable.
swiftc \
    -swift-version 6 \
    -warnings-as-errors \
    -O \
    -I "$TMP_DIR" \
    -L "$TMP_DIR" \
    -lReplyProfile \
    -Xlinker -rpath -Xlinker "$TMP_DIR" \
    -parse-as-library \
    -o "$TMP_DIR/ReplyProfileExample" \
    "$SCRIPT_DIR/Sources/ReplyProfileExample/ReplyProfileExample.swift"

echo "--- Running ReplyProfileExample ---"
"$TMP_DIR/ReplyProfileExample"

# 3. Verify Swift Testing test target compiles cleanly in Swift 6 mode.
swiftc \
    -swift-version 6 \
    -warnings-as-errors \
    -typecheck \
    -I "$TMP_DIR" \
    "$SCRIPT_DIR/Tests/ReplyProfileTests/ReplyProfileTestSuite.swift" \
    "$SCRIPT_DIR/Tests/ReplyProfileTests/ReplyProfileTests.swift"

# 4. Build and run the full ReplyProfile test suite (including 100,000 random multi-cuts).
cat > "$TMP_DIR/TestRunnerMain.swift" << 'EOF'
import Foundation
import ReplyProfile

@main
struct TestRunnerMain {
    static func main() async {
        do {
            let report = try await ReplyProfileTestSuite.runAll(randomCuts: 100_000)
            print(
                "PASS ReplyProfile Swift 6 suite: " +
                "\(report.fixtureCount) shared fixtures, " +
                "\(report.everyByteSplitCount) single-byte splits, " +
                "\(report.everyByteTruncateResumeCount) truncate-resume cuts, " +
                "\(report.randomMultiCutCount) random multi-cuts in \(report.randomMultiCutMillis) ms."
            )
        } catch {
            FileHandle.standardError.write(Data("FAIL: \(error)\n".utf8))
            exit(1)
        }
    }
}
EOF

swiftc \
    -swift-version 6 \
    -warnings-as-errors \
    -O \
    -I "$TMP_DIR" \
    -L "$TMP_DIR" \
    -lReplyProfile \
    -Xlinker -rpath -Xlinker "$TMP_DIR" \
    -parse-as-library \
    -o "$TMP_DIR/ReplyProfileTestRunner" \
    "$SCRIPT_DIR/Tests/ReplyProfileTests/ReplyProfileTestSuite.swift" \
    "$TMP_DIR/TestRunnerMain.swift"

echo "--- Running ReplyProfileTests ---"
"$TMP_DIR/ReplyProfileTestRunner"
