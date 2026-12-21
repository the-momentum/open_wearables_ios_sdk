import XCTest
import HealthKit
@testable import OpenWearablesHealthSDK

final class DeletionIndexTests: XCTestCase {

    private func temporaryDirectory() -> URL {
        let url = FileManager.default.temporaryDirectory.appendingPathComponent("ow-deletion-\(UUID().uuidString)", isDirectory: true)
        addTeardownBlock { try? FileManager.default.removeItem(at: url) }
        return url
    }

    // MARK: - Bloom filter

    func testInsertedIdsAreAlwaysFound() {
        var bloom = DayBloom(capacity: 1000)
        let ids = (0..<1000).map { _ in UUID() }
        ids.forEach { bloom.insert($0) }

        XCTAssertTrue(ids.allSatisfy { bloom.mightContain($0) })
        XCTAssertEqual(bloom.count, 1000)
        XCTAssertFalse(bloom.isOverfull)
    }

    func testFalsePositivesStayNearOnePercentAtCapacity() {
        var bloom = DayBloom(capacity: 2000)
        (0..<2000).forEach { _ in bloom.insert(UUID()) }

        let hits = (0..<20_000).filter { _ in bloom.mightContain(UUID()) }.count
        XCTAssertLessThan(Double(hits) / 20_000, 0.02)
    }

    func testFilterSizeFollowsCapacity() {
        let bloom = DayBloom(capacity: 1000)

        XCTAssertEqual(bloom.bitCount, 9592)
        XCTAssertEqual(bloom.hashCount, 7)
    }

    func testFilterIsOverfullPastItsCapacity() {
        var bloom = DayBloom(capacity: 2)
        (0..<3).forEach { _ in bloom.insert(UUID()) }

        XCTAssertTrue(bloom.isOverfull)
    }

    func testFilterSurvivesEncoding() throws {
        var bloom = DayBloom(capacity: 50)
        let id = UUID()
        bloom.insert(id)

        let data = try PropertyListEncoder().encode(bloom)
        let decoded = try PropertyListDecoder().decode(DayBloom.self, from: data)

        XCTAssertEqual(decoded, bloom)
        XCTAssertTrue(decoded.mightContain(id))
    }

    // MARK: - Day filters of one type

    func testSyncedSamplesGoOnlyToCoveredDays() {
        var state = DeletionIndexState(frontierDay: 100, targetDay: 50)
        let covered = UUID()
        let notYetBuilt = UUID()

        state.insert(covered, day: 101, today: 101)
        state.insert(notYetBuilt, day: 99, today: 101)

        XCTAssertEqual(state.days(containing: covered), [101])
        XCTAssertEqual(state.days(containing: notYetBuilt), [])
        XCTAssertNil(state.days[99])
    }

    func testNothingIsCoveredBeforeTheBuildStarts() {
        var state = DeletionIndexState(targetDay: 50)
        state.insert(UUID(), day: 100, today: 100)

        XCTAssertTrue(state.days.isEmpty)
        XCTAssertFalse(state.isReady)
    }

    func testReadyOnceTheBuildReachesItsTarget() {
        XCTAssertFalse(DeletionIndexState(frontierDay: 51, targetDay: 50).isReady)
        XCTAssertTrue(DeletionIndexState(frontierDay: 50, targetDay: 50).isReady)
    }

    func testReplacingADayDropsTheDeletedId() {
        var state = DeletionIndexState(frontierDay: 10, targetDay: 10)
        let deleted = UUID()
        let kept = UUID()
        state.replaceDay(12, ids: [deleted, kept], today: 20)

        state.replaceDay(12, ids: [kept], today: 20)

        XCTAssertEqual(state.days(containing: kept), [12])
        XCTAssertEqual(state.days(containing: deleted), [])
    }

    func testARebuiltDayStillFindsWhatItHeldBefore() {
        var state = DeletionIndexState(frontierDay: 10, targetDay: 10)
        let deletedMeanwhile = UUID()
        let kept = UUID()
        state.replaceDay(12, ids: [deletedMeanwhile, kept], today: 20)

        state.rebuildDay(12, ids: [kept], today: 20)

        XCTAssertEqual(state.days(containing: deletedMeanwhile), [12])
        XCTAssertEqual(state.days(containing: kept), [12])
    }

    func testAResentDayDropsWhatItHeldBeforeItsRebuild() {
        var state = DeletionIndexState(frontierDay: 10, targetDay: 10)
        let deleted = UUID()
        state.replaceDay(12, ids: [deleted], today: 20)
        state.rebuildDay(12, ids: [UUID()], today: 20)

        state.replaceDay(12, ids: [UUID()], today: 20)

        XCTAssertEqual(state.days(containing: deleted), [])
        XCTAssertNil(state.retired?[12])
    }

    func testAStateWithoutOldFiltersReadsBack() throws {
        let state = DeletionIndexState(frontierDay: 10, targetDay: 10)

        let data = try PropertyListEncoder().encode(state)

        XCTAssertEqual(try PropertyListDecoder().decode(DeletionIndexState.self, from: data), state)
    }

    func testAnEmptyDayHasNoFilter() {
        var state = DeletionIndexState(frontierDay: 10, targetDay: 10)
        state.replaceDay(12, ids: [UUID()], today: 20)

        state.replaceDay(12, ids: [], today: 20)

        XCTAssertNil(state.days[12])
    }

    func testRecentDaysGetRoomToGrow() {
        XCTAssertEqual(DeletionIndexState.capacity(forSamples: 100, day: 20, today: 20), 512)
        XCTAssertEqual(DeletionIndexState.capacity(forSamples: 1000, day: 19, today: 20), 2000)
        XCTAssertEqual(DeletionIndexState.capacity(forSamples: 1000, day: 18, today: 20), 1250)
        XCTAssertEqual(DeletionIndexState.capacity(forSamples: 0, day: 18, today: 20), 32)
    }

    // MARK: - Exact counts

    func testNewSyncedIdsKeepTheCountExact() {
        var bloom = DayBloom(capacity: 1000)
        (0..<10).forEach { _ in bloom.insertUnchecked(UUID()) }

        XCTAssertTrue(bloom.exact)
        XCTAssertEqual(bloom.count, 10)
    }

    func testAnIdSentAgainMakesTheCountInexact() {
        var bloom = DayBloom(capacity: 1000)
        let id = UUID()
        bloom.insert(id)

        bloom.insertUnchecked(id)

        XCTAssertFalse(bloom.exact)
    }

    func testAFilterSavedWithoutExactnessReadsBackInexact() throws {
        var bloom = DayBloom(capacity: 50)
        bloom.insert(UUID())
        let data = try PropertyListEncoder().encode(bloom)
        var plist = try XCTUnwrap(PropertyListSerialization.propertyList(from: data, format: nil) as? [String: Any])
        plist["exact"] = nil
        let old = try PropertyListSerialization.data(fromPropertyList: plist, format: .binary, options: 0)

        XCTAssertFalse(try PropertyListDecoder().decode(DayBloom.self, from: old).exact)
    }

    func testADayWithNothingMissingIsClean() {
        var state = DeletionIndexState(frontierDay: 10, targetDay: 10)
        let ids = [UUID(), UUID()]
        state.replaceDay(12, ids: ids, today: 20)

        XCTAssertEqual(state.check(day: 12, present: ids, addedSinceSync: []), .clean)
    }

    func testADayCountsWhatIsMissing() {
        var state = DeletionIndexState(frontierDay: 10, targetDay: 10)
        let ids = [UUID(), UUID(), UUID()]
        state.replaceDay(12, ids: ids, today: 20)

        XCTAssertEqual(state.check(day: 12, present: [ids[0]], addedSinceSync: []), .missing(2))
    }

    func testASampleAddedSinceTheSyncDoesNotHideADeletion() {
        var state = DeletionIndexState(frontierDay: 10, targetDay: 10)
        let deleted = UUID()
        let kept = UUID()
        let added = UUID()
        state.replaceDay(12, ids: [deleted, kept], today: 20)

        XCTAssertEqual(state.check(day: 12, present: [kept, added], addedSinceSync: [added]), .missing(1))
    }

    func testADayIsUnknownWithoutTheChangesSinceTheSync() {
        var state = DeletionIndexState(frontierDay: 10, targetDay: 10)
        let ids = [UUID()]
        state.replaceDay(12, ids: ids, today: 20)

        XCTAssertEqual(state.check(day: 12, present: ids, addedSinceSync: nil), .unknown)
    }

    func testADayWithAnIdSentAgainIsUnknown() {
        var state = DeletionIndexState(frontierDay: 10, targetDay: 10)
        let id = UUID()
        state.replaceDay(12, ids: [id], today: 20)

        state.insert(id, day: 12, today: 20)

        XCTAssertEqual(state.check(day: 12, present: [id], addedSinceSync: []), .unknown)
    }

    func testARebuiltDayIsUnknownWhileItKeepsItsOldFilter() {
        var state = DeletionIndexState(frontierDay: 10, targetDay: 10)
        let kept = UUID()
        state.replaceDay(12, ids: [UUID(), kept], today: 20)
        state.rebuildDay(12, ids: [kept], today: 20)

        XCTAssertEqual(state.check(day: 12, present: [kept], addedSinceSync: []), .unknown)
    }

    func testADayHoldingMoreThanItsFilterKnowsIsUnknown() {
        var state = DeletionIndexState(frontierDay: 10, targetDay: 10)
        let id = UUID()
        state.replaceDay(12, ids: [id], today: 20)

        XCTAssertEqual(state.check(day: 12, present: [id, UUID()], addedSinceSync: []), .unknown)
    }

    // MARK: - Resolution progress

    func testNewDeletionsKeepWhatIsAccountedButCheckDaysAgain() {
        let first: Set<UUID> = [UUID(), UUID()]
        var state = DeletionIndexState(frontierDay: 10, targetDay: 10)
        state.progress = DeletionProgress(accounted: 1, checkedDays: [12, 13], pendingKey: DeletionProgress.key(first))

        XCTAssertEqual(state.progress(for: first).checkedDays, [12, 13])
        let grown = state.progress(for: first.union([UUID()]))
        XCTAssertEqual(grown.accounted, 1)
        XCTAssertEqual(grown.checkedDays, [])
    }

    func testMoreAccountedThanPendingStartsOver() {
        let ids: Set<UUID> = [UUID()]
        var state = DeletionIndexState(frontierDay: 10, targetDay: 10)
        state.progress = DeletionProgress(accounted: 2, checkedDays: [12], pendingKey: DeletionProgress.key(ids))

        XCTAssertEqual(state.progress(for: ids), DeletionProgress(pendingKey: DeletionProgress.key(ids)))
    }

    func testProgressSurvivesEncoding() throws {
        var state = DeletionIndexState(frontierDay: 10, targetDay: 10)
        state.progress = DeletionProgress(accounted: 3, checkedDays: [12], pendingKey: 7)

        let data = try PropertyListEncoder().encode(state)

        XCTAssertEqual(try PropertyListDecoder().decode(DeletionIndexState.self, from: data), state)
    }

    func testMovingTheTargetForwardDropsOlderDays() {
        var state = DeletionIndexState(frontierDay: 10, targetDay: 10)
        state.replaceDay(10, ids: [UUID()], today: 20)
        state.replaceDay(15, ids: [UUID()], today: 20)

        state.retarget(to: 12)

        XCTAssertEqual(state.days.keys.sorted(), [15])
        XCTAssertTrue(state.isReady)
    }

    func testATargetMovedForwardAndBackRebuildsTheDroppedDays() {
        var state = DeletionIndexState(frontierDay: 100, targetDay: 100)
        state.replaceDay(105, ids: [UUID()], today: 120)

        state.retarget(to: 110)
        state.retarget(to: 100)

        XCTAssertEqual(state.frontierDay, 110)
        XCTAssertFalse(state.isReady)
    }

    func testMovingTheTargetBackReopensTheBuild() {
        var state = DeletionIndexState(frontierDay: 10, targetDay: 10)

        state.retarget(to: 5)

        XCTAssertFalse(state.isReady)
    }

    func testDaysAreUTC() {
        let lateEvening = ISO8601DateFormatter().date(from: "2026-12-15T23:59:59Z")!
        let midnight = ISO8601DateFormatter().date(from: "2026-12-16T00:00:00Z")!

        XCTAssertEqual(DeletionDay.number(midnight) - DeletionDay.number(lateEvening), 1)
        XCTAssertEqual(DeletionDay.start(DeletionDay.number(lateEvening)), ISO8601DateFormatter().date(from: "2026-12-15T00:00:00Z"))
    }

    // MARK: - Store

    func testStateIsWrittenOnFlushAndReadBack() {
        let directory = temporaryDirectory()
        let id = UUID()
        let store = DeletionIndexStore(directory: directory)
        store.update("HKQuantityTypeIdentifierHeartRate", targetDay: 10) { state in
            state.frontierDay = 10
            state.replaceDay(11, ids: [id], today: 11)
        }
        store.flush()

        let reloaded = DeletionIndexStore(directory: directory).state("HKQuantityTypeIdentifierHeartRate", targetDay: 10)

        XCTAssertEqual(reloaded.days(containing: id), [11])
        XCTAssertTrue(reloaded.isReady)
    }

    func testFilesByteCountSumsOnlyTheFilterFiles() throws {
        let directory = temporaryDirectory()
        let store = DeletionIndexStore(directory: directory)
        XCTAssertEqual(store.filesByteCount(), 0)
        for type in ["HKQuantityTypeIdentifierHeartRate", "HKQuantityTypeIdentifierStepCount"] {
            store.update(type, targetDay: 10) { $0.replaceDay(11, ids: [UUID()], today: 11) }
        }
        XCTAssertTrue(store.addPending("HKQuantityTypeIdentifierStepCount", ids: [UUID()]))
        store.flush()

        let plists = try FileManager.default.contentsOfDirectory(at: directory, includingPropertiesForKeys: nil)
            .filter { $0.pathExtension == "plist" }
            .map { try Data(contentsOf: $0).count }

        XCTAssertEqual(plists.count, 2)
        XCTAssertEqual(store.filesByteCount(), plists.reduce(0, +))
    }

    func testPendingDeletionsSurviveARestart() {
        let directory = temporaryDirectory()
        let first = UUID()
        let second = UUID()
        let store = DeletionIndexStore(directory: directory)
        XCTAssertTrue(store.addPending("HKQuantityTypeIdentifierStepCount", ids: [first, second, first]))
        store.removePending("HKQuantityTypeIdentifierStepCount", ids: [second])

        let pending = DeletionIndexStore(directory: directory).pendingDeletions()

        XCTAssertEqual(pending, ["HKQuantityTypeIdentifierStepCount": [first]])
    }

    func testUnsavedDeletionsStayInMemoryAndAreSavedLater() throws {
        let directory = temporaryDirectory()
        try Data().write(to: directory)
        let store = DeletionIndexStore(directory: directory)
        let id = UUID()

        XCTAssertFalse(store.addPending("HKQuantityTypeIdentifierStepCount", ids: [id]))
        XCTAssertEqual(store.unsavedPendingCount(), 1)
        XCTAssertEqual(store.pendingDeletions()["HKQuantityTypeIdentifierStepCount"], [id])

        try FileManager.default.removeItem(at: directory)
        store.flush()

        XCTAssertEqual(store.unsavedPendingCount(), 0)
        XCTAssertEqual(DeletionIndexStore(directory: directory).pendingDeletions()["HKQuantityTypeIdentifierStepCount"], [id])
    }

    func testUnsavedDeletionsReportWhetherTheyReachedDisk() throws {
        let directory = temporaryDirectory()
        try Data().write(to: directory)
        let store = DeletionIndexStore(directory: directory)
        store.addPending("HKQuantityTypeIdentifierStepCount", ids: [UUID()])

        XCTAssertFalse(store.savePendingIfUnsaved())

        try FileManager.default.removeItem(at: directory)

        XCTAssertTrue(store.savePendingIfUnsaved())
        XCTAssertEqual(store.unsavedPendingCount(), 0)
    }

    func testAFailedFlushIsRetried() throws {
        let directory = temporaryDirectory()
        try Data().write(to: directory)
        let store = DeletionIndexStore(directory: directory)
        store.update("HKQuantityTypeIdentifierStepCount", targetDay: 1) { $0.frontierDay = 1 }
        store.flush()

        try FileManager.default.removeItem(at: directory)
        store.flush()

        XCTAssertTrue(DeletionIndexStore(directory: directory).state("HKQuantityTypeIdentifierStepCount", targetDay: 1).isReady)
    }

    func testClearRemovesEverything() {
        let directory = temporaryDirectory()
        let store = DeletionIndexStore(directory: directory)
        _ = store.addPending("HKQuantityTypeIdentifierStepCount", ids: [UUID()])
        store.update("HKQuantityTypeIdentifierStepCount", targetDay: 1) { $0.frontierDay = 1 }
        store.flush()

        store.clear()

        XCTAssertFalse(FileManager.default.fileExists(atPath: directory.path))
        XCTAssertTrue(DeletionIndexStore(directory: directory).pendingDeletions().isEmpty)
        XCTAssertFalse(store.state("HKQuantityTypeIdentifierStepCount", targetDay: 1).isReady)
    }

    func testClearedStoreDoesNotWriteFilesBack() {
        let directory = temporaryDirectory()
        let store = DeletionIndexStore(directory: directory)
        store.clear()

        XCTAssertTrue(store.addPending("HKQuantityTypeIdentifierStepCount", ids: [UUID()]))
        store.update("HKQuantityTypeIdentifierStepCount", targetDay: 1) { $0.frontierDay = 1 }
        store.flush()
        XCTAssertTrue(store.savePendingIfUnsaved())

        XCTAssertFalse(FileManager.default.fileExists(atPath: directory.path))
    }

    func testSignOutGivesTheNextUserAFreshStore() {
        withIsolatedSDK { sdk, _ in
            let before = sdk.deletionStore()
            sdk.clearDeletionIndex()
            XCTAssertFalse(before === sdk.deletionStore())
        }
    }

    // MARK: - SDK

    func testOnlyAGoodQueryInThisProcessCountsAsReported() {
        withIsolatedSDK { sdk, _ in
            let type = HKQuantityType.quantityType(forIdentifier: .heartRate)!
            sdk.clearDeletionIndex()
            XCTAssertFalse(sdk.deletionQuerySucceeded(type))

            sdk.setDeletionQuerySucceeded(type, true)
            XCTAssertTrue(sdk.deletionQuerySucceeded(type))

            sdk.setDeletionQuerySucceeded(type, false)
            XCTAssertFalse(sdk.deletionQuerySucceeded(type))
        }
    }

    func testRetiredFiltersWaitForAGoodQueryAfterTheRebuild() {
        withIsolatedSDK { sdk, _ in
            let type = HKQuantityType.quantityType(forIdentifier: .heartRate)!
            sdk.clearDeletionIndex()
            let store = sdk.deletionStore()
            let target = sdk.deletionTargetDay()
            let day = DeletionDay.number(Date())
            store.update(type.identifier, targetDay: target) { state in
                state.frontierDay = target
                state.insert(UUID(), day: day, today: day)
            }
            sdk.setDeletionQuerySucceeded(type, true)

            sdk.storeRebuiltDay(type, day: day, ids: [UUID()], store: store)
            XCTAssertNotNil(sdk.releaseRetiredIfReported(type, store: store, targetDay: target, hasPending: false).retired?[day])

            store.flush()
            let restarted = DeletionIndexStore(directory: store.directory)
            XCTAssertNotNil(sdk.releaseRetiredIfReported(type, store: restarted, targetDay: target, hasPending: false).retired?[day])

            sdk.setDeletionQuerySucceeded(type, true)
            XCTAssertNotNil(sdk.releaseRetiredIfReported(type, store: restarted, targetDay: target, hasPending: true).retired?[day])
            XCTAssertNil(sdk.releaseRetiredIfReported(type, store: restarted, targetDay: target, hasPending: false).retired)
        }
    }

    func testOnlySeriesTypesReplaceDays() {
        XCTAssertTrue(OpenWearablesHealthSDK.replacesDaysOnDeletion(HKQuantityType.quantityType(forIdentifier: .heartRate)!))
        XCTAssertTrue(OpenWearablesHealthSDK.replacesDaysOnDeletion(HKQuantityType.quantityType(forIdentifier: .stepCount)!))
        XCTAssertFalse(OpenWearablesHealthSDK.replacesDaysOnDeletion(HKQuantityType.quantityType(forIdentifier: .dietaryWater)!))
        XCTAssertFalse(OpenWearablesHealthSDK.replacesDaysOnDeletion(HKCategoryType.categoryType(forIdentifier: .sleepAnalysis)!))
        XCTAssertFalse(OpenWearablesHealthSDK.replacesDaysOnDeletion(HKObjectType.workoutType()))
    }

    func testReplaceRangeNamesTypeAndBounds() {
        let start = ISO8601DateFormatter().date(from: "2026-12-15T00:00:00Z")!
        let range = OpenWearablesHealthSDK.replaceRange(
            type: HKQuantityType.quantityType(forIdentifier: .heartRate)!, start: start, end: start.addingTimeInterval(86_400)
        )

        XCTAssertEqual(range, [
            "type": "HKQuantityTypeIdentifierHeartRate",
            "start": "2026-12-15T00:00:00Z",
            "end": "2026-12-16T00:00:00Z",
        ])
    }

    func testEachUserHasItsOwnIndex() {
        withIsolatedSDK(userId: "user-a") { sdk, stateDirectory in
            let store = sdk.deletionStore()

            XCTAssertTrue(store.directory.path.hasPrefix(stateDirectory.path))
            XCTAssertEqual(store.directory.lastPathComponent, "user.user-a")
            XCTAssertTrue(store === sdk.deletionStore())
        }
    }
}
