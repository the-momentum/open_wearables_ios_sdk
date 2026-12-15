import XCTest
@testable import OpenWearablesHealthSDK

final class SyncRestoreTests: XCTestCase {

    private let day: TimeInterval = 24 * 60 * 60
    private let heartRate = "HKQuantityTypeIdentifierHeartRate"

    private func date(_ iso: String) -> Date {
        let formatter = ISO8601DateFormatter()
        formatter.formatOptions = [.withInternetDateTime, .withFractionalSeconds]
        return formatter.date(from: iso) ?? ISO8601DateFormatter().date(from: iso)!
    }

    private func entry(
        _ sdkTypes: [String]?, start: String, end: String, completed: Bool? = nil, exportedStart: String? = nil
    ) -> [String: Any] {
        var entry: [String: Any] = [
            "type": "x",
            "kind": "series",
            "historicalSyncCompleted": completed.map { $0 as Any } ?? NSNull(),
            "coveredRange": ["startDate": start, "endDate": end],
            "exportedRange": exportedStart.map { ["startDate": $0, "endDate": end] as Any } ?? NSNull(),
        ]
        if let sdkTypes = sdkTypes { entry["sdkTypes"] = sdkTypes }
        return entry
    }

    private func status(_ entries: [String: Any]...) -> Data {
        try! JSONSerialization.data(withJSONObject: ["provider": "apple", "dataTypes": entries])
    }

    func testHeldSpanIsSkippedLessTheOverlapAtBothEnds() {
        let json = status(entry([heartRate], start: "2026-01-01T00:00:00Z", end: "2026-12-01T00:00:00.823011Z"))

        let windows = SyncRestore.windows(statusJSON: json, typeIdentifiers: [heartRate, "HKQuantityTypeIdentifierStepCount"], overlap: day)

        XCTAssertEqual(windows.keys.sorted(), [heartRate])
        XCTAssertEqual(windows[heartRate]?.heldFrom, date("2026-01-02T00:00:00Z"))
        XCTAssertEqual(windows[heartRate]!.heldUntil.timeIntervalSince1970,
                       date("2026-11-30T00:00:00.823Z").timeIntervalSince1970, accuracy: 0.001)
    }

    func testServerWithoutSdkTypesRestoresNothing() {
        let json = status(entry(nil, start: "2026-01-01T00:00:00Z", end: "2026-12-01T00:00:00Z"))

        XCTAssertTrue(SyncRestore.windows(statusJSON: json, typeIdentifiers: [heartRate], overlap: day).isEmpty)
    }

    func testSpanShorterThanTheOverlapIsSentAgain() {
        let json = status(entry([heartRate], start: "2026-12-01T00:00:00Z", end: "2026-12-02T12:00:00Z"))

        XCTAssertTrue(SyncRestore.windows(statusJSON: json, typeIdentifiers: [heartRate], overlap: day).isEmpty)
    }

    func testLatestExportThatStoppedShortResumesFromWhereItGot() {
        let json = status(entry(
            [heartRate], start: "2026-01-01T00:00:00Z", end: "2026-12-01T00:00:00Z",
            completed: false, exportedStart: "2026-06-01T00:00:00Z"
        ))

        XCTAssertEqual(SyncRestore.windows(statusJSON: json, typeIdentifiers: [heartRate], overlap: day)[heartRate]?.heldFrom,
                       date("2026-06-02T00:00:00Z"))
    }

    func testTypeSharingAnEntryIsSentInFullUntilAnExportFinished() {
        let move = "HKQuantityTypeIdentifierAppleMoveTime"
        let group = ["HKQuantityTypeIdentifierAppleExerciseTime", move]
        let unknown = status(entry(group, start: "2026-01-01T00:00:00Z", end: "2026-12-01T00:00:00Z"))
        let finished = status(entry(group, start: "2026-01-01T00:00:00Z", end: "2026-12-01T00:00:00Z", completed: true))

        XCTAssertTrue(SyncRestore.windows(statusJSON: unknown, typeIdentifiers: [move], overlap: day).isEmpty)
        XCTAssertEqual(SyncRestore.windows(statusJSON: finished, typeIdentifiers: [move], overlap: day).keys.sorted(), [move])
    }

    func testSavedCursorCountsAsProgress() {
        withIsolatedSDK { sdk, _ in
            _ = sdk.startNewSyncState(fullExport: true, types: [], restoreWindows: [
                heartRate: RestoreWindow(heldFrom: date("2026-01-02T00:00:00Z"), heldUntil: date("2026-11-30T00:00:00Z")),
            ])
            XCTAssertFalse(sdk.hasResumableSyncSession())

            sdk.updateTypeProgress(
                typeIdentifier: heartRate, sentInChunk: 0, isComplete: false, anchorData: nil,
                olderThan: date("2026-01-02T00:00:00Z")
            )

            XCTAssertTrue(sdk.hasResumableSyncSession())
            XCTAssertEqual(sdk.loadSyncState()?.restoreWindows?[heartRate]?.heldFrom, date("2026-01-02T00:00:00Z"))
        }
    }
}
