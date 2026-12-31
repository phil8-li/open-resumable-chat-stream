#if canImport(Testing)
import Testing

@Suite("ReplyProfile")
struct ReplyProfileTests {
    @Test("Shared recorded fixtures match expected.json")
    func sharedFixtures() async throws {
        let count = try await ReplyProfileTestSuite.testSharedFixtures()
        #expect(count >= 19)
    }

    @Test("Unknown events, extra fields, bad optionals, duplicates, cursor order, gaps, and atomic errors")
    func unknownVsGapAndProtocolRules() async throws {
        try await ReplyProfileTestSuite.testUnknownVsGapAndProtocolRules()
    }

    @Test("Strict JSON, safe integers, surrogates, UTF-8, BOM, blank lines, maxLineBytes, and short-circuit")
    func strictJSONAndUTF8EdgeCases() async throws {
        try await ReplyProfileTestSuite.testStrictJSONAndUTF8EdgeCases()
    }

    @Test("Pull-based no run-ahead, withdrawal scrub, transport drop, and cancellation")
    func pullBasedWithdrawalTransportAndCancellation() async throws {
        try await ReplyProfileTestSuite.testPullBasedNoRunAheadWithdrawalTransportAndCancellation()
    }

    @Test("Cut anywhere: every single byte split and truncate-then-resume")
    func cutAnywhereEveryByte() async throws {
        let result = try await ReplyProfileTestSuite.testCutAnywhereEveryByte()
        #expect(result.splits > 0)
        #expect(result.truncateResumes == result.splits)
    }

    @Test("100,000 deterministic random multi-chunk cuts")
    func randomMultiCuts() async throws {
        let result = try await ReplyProfileTestSuite.testRandomMultiCuts(count: 100_000)
        #expect(result.count == 100_000)
    }
}
#endif
