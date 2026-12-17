import Foundation
import HealthKit

extension OpenWearablesHealthSDK {

    // MARK: - Day replacement on deletion
    //
    // HealthKit reports a deletion with the sample id only. Each quantity type keeps a Bloom filter of its
    // sample ids per UTC day for a year, so a deleted id leads back to its day. That day is read again and
    // sent whole with `data.replaceRanges`, and the backend replaces what it holds in the range.

    internal static let deletionIndexRetentionDays = 365
    internal static let deletionIndexWindowDays = 7

    /// Food and water stay out: their items keep their own ids on the server and are removed by id.
    internal static func replacesDaysOnDeletion(_ type: HKSampleType) -> Bool {
        type is HKQuantityType && !type.identifier.hasPrefix("HKQuantityTypeIdentifierDietary")
    }

    internal func deletionStore() -> DeletionIndexStore {
        let directory = stateBaseDirectory()
            .appendingPathComponent("health_deletion_index", isDirectory: true)
            .appendingPathComponent(userKey(), isDirectory: true)
        deletionStoreLock.lock(); defer { deletionStoreLock.unlock() }
        if let store = deletionStoreCache, store.directory == directory { return store }
        let store = DeletionIndexStore(directory: directory)
        deletionStoreCache = store
        return store
    }

    internal func clearDeletionIndex() {
        deletionStore().clear()
    }

    internal func deletionTargetDay(now: Date = Date()) -> Int {
        let yearBack = DeletionDay.number(now) - OpenWearablesHealthSDK.deletionIndexRetentionDays
        guard let start = syncStartDate() else { return yearBack }
        return max(yearBack, DeletionDay.number(start))
    }

    /// A deletion that can't be written stays in memory until a later write succeeds; the sync goes on.
    internal func enqueueDeletions(type: HKSampleType, objects: [HKDeletedObject]?) {
        guard OpenWearablesHealthSDK.replacesDaysOnDeletion(type), let objects = objects, !objects.isEmpty else { return }
        if !deletionStore().addPending(type.identifier, ids: objects.map(\.uuid)) {
            logDiagnostic("\(shortTypeName(type.identifier)): could not save \(objects.count) deletions, kept in memory")
        }
    }

    internal func recordSyncedSamples(type: HKSampleType, samples: [HKSample]) {
        guard OpenWearablesHealthSDK.replacesDaysOnDeletion(type), !samples.isEmpty else { return }
        let today = DeletionDay.number(Date())
        deletionStore().update(type.identifier, targetDay: deletionTargetDay()) { state in
            guard state.frontierDay != nil else { return }
            for sample in samples {
                state.insert(sample.uuid, day: DeletionDay.number(sample.startDate), today: today)
            }
        }
    }

    // MARK: - Maintenance after a sync

    private final class MaintenanceRun {
        let store: DeletionIndexStore
        let types: [HKSampleType]
        let endpoint: URL
        let generation: Int
        let trigger: SyncTrigger
        let deadline: Date
        let startedAt = Date()
        var windowsBuilt = 0
        var samplesIndexed = 0
        var daysResent = 0
        var deletionsResolved = 0
        var deletionsUnresolved = 0
        var notFoundByType: [String: Int] = [:]
        var daysRebuilt = 0

        init(
            store: DeletionIndexStore, types: [HKSampleType], endpoint: URL, generation: Int, trigger: SyncTrigger,
            deadline: Date
        ) {
            self.store = store
            self.types = types
            self.endpoint = endpoint
            self.generation = generation
            self.trigger = trigger
            self.deadline = deadline
        }
    }

    private func maintenanceBudget() -> TimeInterval {
        guard let remaining = backgroundTimeRemainingIfInBackground() else { return 20 }
        return min(remaining - 10, 15)
    }

    private func hasMaintenanceTime(_ run: MaintenanceRun) -> Bool {
        if isSyncCancelled(generation: run.generation) || Date() >= run.deadline { return false }
        if let remaining = backgroundTimeRemainingIfInBackground(), remaining < 10 { return false }
        return true
    }

    /// Runs inside the sync slot: sends days with pending deletions, builds filters back in time, then
    /// rebuilds days that outgrew their filter. Stops when its time budget runs out; the next sync continues.
    internal func runDeletionMaintenance(
        types: [HKSampleType], endpoint: URL, generation: Int, trigger: SyncTrigger,
        completion: @escaping () -> Void
    ) {
        let indexed = types.filter { OpenWearablesHealthSDK.replacesDaysOnDeletion($0) }
        let budget = maintenanceBudget()
        guard !indexed.isEmpty, budget > 0 else {
            deletionStore().flush()
            completion()
            return
        }
        let run = MaintenanceRun(
            store: deletionStore(), types: indexed, endpoint: endpoint, generation: generation, trigger: trigger,
            deadline: Date().addingTimeInterval(budget)
        )
        resolvePendingDeletions(run) { [weak self] in
            self?.buildDeletionIndex(run, typeIndex: 0) { [weak self] in
                self?.rebuildOverfullDays(run) { [weak self] in
                    self?.finishMaintenance(run)
                    completion()
                }
            }
        }
    }

    private func finishMaintenance(_ run: MaintenanceRun) {
        let store = run.store
        guard !isSyncCancelled(generation: run.generation) else { return }
        store.flush()
        let target = deletionTargetDay()
        let states = run.types.map { store.state($0.identifier, targetDay: target) }
        let ready = states.filter(\.isReady).count
        let kb = states.reduce(0) { $0 + $1.byteCount } / 1024
        let fileKB = store.filesByteCount() / 1024
        let pending = store.pendingDeletions().values.reduce(0) { $0 + $1.count }
        let unsaved = store.unsavedPendingCount()
        let ms = Int(Date().timeIntervalSince(run.startedAt) * 1000)
        logDiagnostic(
            "Deletion index: \(ready)/\(run.types.count) types ready, \(kb) KB (\(fileKB) KB in files), built \(run.windowsBuilt) windows " +
            "(\(run.samplesIndexed) samples), resent \(run.daysResent) days for \(run.deletionsResolved) deletions, " +
            "\(run.deletionsUnresolved) not in filters, \(run.daysRebuilt) days rebuilt, \(pending) pending" +
            (unsaved > 0 ? " (\(unsaved) not saved)" : "") + ", \(ms) ms"
        )
        sendDeletionsNotFoundLog(run.notFoundByType)
    }

    // MARK: Pending deletions

    private struct DayResend {
        let type: HKSampleType
        let day: Int
        let ids: [UUID]
    }

    private func resolvePendingDeletions(_ run: MaintenanceRun, completion: @escaping () -> Void) {
        let store = run.store
        let target = deletionTargetDay()
        var resends: [DayResend] = []
        var remainingDays: [UUID: Set<Int>] = [:]
        for type in run.types {
            guard let ids = store.pendingDeletions()[type.identifier] else { continue }
            let state = store.state(type.identifier, targetDay: target)
            var byDay: [Int: [UUID]] = [:]
            var unresolved: [UUID] = []
            for id in ids {
                let days = state.days(containing: id)
                if days.isEmpty {
                    if state.isReady { unresolved.append(id) }
                    continue
                }
                remainingDays[id] = Set(days)
                days.forEach { byDay[$0, default: []].append(id) }
            }
            if !unresolved.isEmpty {
                run.deletionsUnresolved += unresolved.count
                run.notFoundByType[type.identifier] = unresolved.count
                store.removePending(type.identifier, ids: unresolved)
                logDiagnostic("\(shortTypeName(type.identifier)): \(unresolved.count) deletions not in the day filters, ignored")
            }
            resends += byDay.keys.sorted().map { DayResend(type: type, day: $0, ids: byDay[$0]!) }
        }
        resendDays(run, resends: resends, index: 0, remainingDays: remainingDays, completion: completion)
    }

    private func resendDays(
        _ run: MaintenanceRun, resends: [DayResend], index: Int, remainingDays: [UUID: Set<Int>],
        completion: @escaping () -> Void
    ) {
        guard index < resends.count, hasMaintenanceTime(run) else { completion(); return }
        let resend = resends[index]
        let dayStart = DeletionDay.start(resend.day)
        let rangeStart = max(dayStart, syncStartDate() ?? dayStart)
        let rangeEnd = DeletionDay.start(resend.day + 1)

        readSamples(type: resend.type, from: rangeStart, to: rangeEnd) { [weak self] samples in
            guard let self = self else { completion(); return }
            guard self.hasMaintenanceTime(run), let samples = samples, let credential = self.authCredential else {
                completion()
                return
            }

            var payload = self.buildCombinedPayload(samples: samples)
            var data = payload["data"] as? [String: Any] ?? [:]
            data["replaceRanges"] = [OpenWearablesHealthSDK.replaceRange(type: resend.type, start: rangeStart, end: rangeEnd)]
            payload["data"] = data
            let context = SyncRequestContext(inBackground: self.backgroundTimeRemainingIfInBackground() != nil, trigger: run.trigger)
            self.logDiagnostic("  \(self.shortTypeName(resend.type.identifier)): resending \(samples.count) samples of day \(OpenWearablesHealthSDK.dayLabel(resend.day)) for \(resend.ids.count) deletions")

            self.uploadCombinedPayload(
                payload: payload, endpoint: run.endpoint, credential: credential,
                generation: run.generation, syncContext: context
            ) { [weak self] ok in
                guard let self = self else { completion(); return }
                guard ok else {
                    self.resendDays(run, resends: resends, index: index + 1, remainingDays: remainingDays, completion: completion)
                    return
                }
                let today = DeletionDay.number(Date())
                let store = run.store
                store.update(resend.type.identifier, targetDay: self.deletionTargetDay()) { state in
                    state.replaceDay(resend.day, ids: samples.map(\.uuid), today: today)
                }
                var remaining = remainingDays
                var done: [UUID] = []
                for id in resend.ids {
                    remaining[id]?.remove(resend.day)
                    if remaining[id]?.isEmpty ?? true { done.append(id) }
                }
                store.removePending(resend.type.identifier, ids: done)
                store.flush()
                run.daysResent += 1
                run.deletionsResolved += done.count
                self.resendDays(run, resends: resends, index: index + 1, remainingDays: remaining, completion: completion)
            }
        }
    }

    internal static func replaceRange(type: HKSampleType, start: Date, end: Date) -> [String: String] {
        let formatter = ISO8601DateFormatter()
        return ["type": type.identifier, "start": formatter.string(from: start), "end": formatter.string(from: end)]
    }

    private static func dayLabel(_ day: Int) -> String {
        let formatter = ISO8601DateFormatter()
        formatter.formatOptions = [.withFullDate]
        return formatter.string(from: DeletionDay.start(day))
    }

    // MARK: Build

    private func buildDeletionIndex(_ run: MaintenanceRun, typeIndex: Int, completion: @escaping () -> Void) {
        guard typeIndex < run.types.count else { completion(); return }
        guard hasMaintenanceTime(run) else { completion(); return }
        let type = run.types[typeIndex]
        let target = deletionTargetDay()
        let today = DeletionDay.number(Date())
        let store = run.store
        let state = store.state(type.identifier, targetDay: target)
        if state.isReady {
            buildDeletionIndex(run, typeIndex: typeIndex + 1, completion: completion)
            return
        }

        let endDay = state.frontierDay ?? today + 2
        let startDay = max(target, endDay - OpenWearablesHealthSDK.deletionIndexWindowDays)
        readSamples(type: type, from: DeletionDay.start(startDay), to: DeletionDay.start(endDay)) { [weak self] samples in
            guard let self = self else { completion(); return }
            guard !self.isSyncCancelled(generation: run.generation), let samples = samples else { completion(); return }
            var byDay: [Int: [UUID]] = [:]
            for sample in samples {
                byDay[DeletionDay.number(sample.startDate), default: []].append(sample.uuid)
            }
            store.update(type.identifier, targetDay: target) { state in
                for (day, ids) in byDay { state.replaceDay(day, ids: ids, today: today) }
                state.frontierDay = startDay
            }
            run.windowsBuilt += 1
            run.samplesIndexed += samples.count
            self.buildDeletionIndex(run, typeIndex: typeIndex, completion: completion)
        }
    }

    // MARK: Overfull days

    /// A day a pending deletion still maps to is left as it is: rebuilt from HealthKit it would lose that id.
    /// Old filters of rebuilt days go once a type has no pending deletion: the sync before this run reported
    /// every deletion since their rebuild.
    private func rebuildOverfullDays(_ run: MaintenanceRun, completion: @escaping () -> Void) {
        let store = run.store
        let target = deletionTargetDay()
        let pending = store.pendingDeletions()
        let overfull = run.types.flatMap { type -> [(HKSampleType, Int)] in
            var state = store.state(type.identifier, targetDay: target)
            let ids = pending[type.identifier] ?? []
            if ids.isEmpty, state.retired != nil {
                store.update(type.identifier, targetDay: target) { $0.retired = nil }
                state.retired = nil
            }
            let owed = Set(ids.flatMap { state.days(containing: $0) })
            return state.days
                .filter { $0.value.isOverfull && !owed.contains($0.key) && state.retired?[$0.key] == nil }
                .map { (type, $0.key) }
        }
        rebuildDays(run, days: overfull, index: 0, completion: completion)
    }

    private func rebuildDays(_ run: MaintenanceRun, days: [(HKSampleType, Int)], index: Int, completion: @escaping () -> Void) {
        guard index < days.count, hasMaintenanceTime(run) else { completion(); return }
        let (type, day) = days[index]
        readSamples(type: type, from: DeletionDay.start(day), to: DeletionDay.start(day + 1)) { [weak self] samples in
            guard let self = self else { completion(); return }
            guard !self.isSyncCancelled(generation: run.generation), let samples = samples else { completion(); return }
            let today = DeletionDay.number(Date())
            run.store.update(type.identifier, targetDay: self.deletionTargetDay()) { state in
                state.rebuildDay(day, ids: samples.map(\.uuid), today: today)
            }
            run.daysRebuilt += 1
            self.rebuildDays(run, days: days, index: index + 1, completion: completion)
        }
    }

    // MARK: HealthKit

    /// Samples whose start falls in `[start, end)`, or nil when HealthKit could not be read.
    private func readSamples(type: HKSampleType, from start: Date, to end: Date, completion: @escaping ([HKSample]?) -> Void) {
        let predicate = HKQuery.predicateForSamples(withStart: start, end: end, options: .strictStartDate)
        let query = HKSampleQuery(sampleType: type, predicate: predicate, limit: HKObjectQueryNoLimit, sortDescriptors: nil) {
            [weak self] _, samples, error in
            if let error = error {
                if self?.isProtectedDataError(error) == true { self?.pendingSyncAfterUnlock = true }
                self?.logDiagnostic("\(self?.shortTypeName(type.identifier) ?? type.identifier): deletion index read failed - \(error.localizedDescription)")
                completion(nil)
                return
            }
            completion(samples ?? [])
        }
        healthStore.execute(query)
    }
}
