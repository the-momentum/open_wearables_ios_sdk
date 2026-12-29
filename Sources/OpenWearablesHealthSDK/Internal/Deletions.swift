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
    /// Above this many pending deletions of a type, days are ordered by a sample of them and all days are checked.
    internal static let deletionMatchLimit = 2000

    /// Food and water stay out: their items keep their own ids on the server and are removed by id.
    internal static func replacesDaysOnDeletion(_ type: HKSampleType) -> Bool {
        type is HKQuantityType && !sendsDeletedIds(type)
    }

    /// Food and water items: a deleted one is sent by id in `data.deletions`, in the round that reported it.
    internal static func sendsDeletedIds(_ type: HKSampleType) -> Bool {
        type.identifier.hasPrefix("HKQuantityTypeIdentifierDietary")
    }

    internal static func deletionEntries(type: HKSampleType, ids: [UUID]) -> [[String: String]] {
        guard sendsDeletedIds(type) else { return [] }
        return ids.map { ["id": $0.uuidString, "type": type.identifier] }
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

    /// Types whose last anchored query in this process succeeded, so every deletion up to it was reported.
    /// Held in memory only: after a restart a type counts as unknown until its next good query.
    internal func setDeletionQuerySucceeded(_ type: HKSampleType, _ succeeded: Bool) {
        deletionStoreLock.lock(); defer { deletionStoreLock.unlock() }
        if succeeded { deletionQuerySucceededTypes.insert(type.identifier) } else { deletionQuerySucceededTypes.remove(type.identifier) }
    }

    internal func deletionQuerySucceeded(_ type: HKSampleType) -> Bool {
        deletionStoreLock.lock(); defer { deletionStoreLock.unlock() }
        return deletionQuerySucceededTypes.contains(type.identifier)
    }

    internal func clearDeletionIndex() {
        deletionStore().clear()
        deletionStoreLock.lock(); defer { deletionStoreLock.unlock() }
        deletionStoreCache = nil
        deletionQuerySucceededTypes.removeAll()
    }

    internal func deletionTargetDay(now: Date = Date()) -> Int {
        let yearBack = DeletionDay.number(now) - OpenWearablesHealthSDK.deletionIndexRetentionDays
        guard let start = syncStartDate() else { return yearBack }
        return max(yearBack, DeletionDay.number(start))
    }

    /// A deletion that can't be written stays in memory until a later write succeeds; the sync goes on.
    internal func enqueueDeletions(type: HKSampleType, objects: [HKDeletedObject]?, store: DeletionIndexStore? = nil) {
        guard OpenWearablesHealthSDK.replacesDaysOnDeletion(type), let objects = objects, !objects.isEmpty else { return }
        if !(store ?? deletionStore()).addPending(type.identifier, ids: objects.map(\.uuid)) {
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
        var daysChecked = 0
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
            "(\(run.samplesIndexed) samples), checked \(run.daysChecked) days, resent \(run.daysResent), " +
            "\(run.deletionsResolved) deletions resolved, " +
            "\(run.deletionsUnresolved) not in filters, \(run.daysRebuilt) days rebuilt, \(pending) pending" +
            (unsaved > 0 ? " (\(unsaved) not saved)" : "") + ", \(ms) ms"
        )
        sendDeletionsNotFoundLog(run.notFoundByType)
    }

    // MARK: Pending deletions

    private func resolvePendingDeletions(_ run: MaintenanceRun, completion: @escaping () -> Void) {
        let pending = run.store.pendingDeletions()
        let types = run.types.filter { pending[$0.identifier] != nil }
        resolveDeletions(run, types: types, index: 0, completion: completion)
    }

    private func resolveDeletions(_ run: MaintenanceRun, types: [HKSampleType], index: Int, completion: @escaping () -> Void) {
        guard index < types.count, hasMaintenanceTime(run) else { completion(); return }
        let type = types[index]
        let next = { [weak self] in
            guard let self = self else { completion(); return }
            self.resolveDeletions(run, types: types, index: index + 1, completion: completion)
        }
        checkDays(run, type: type, days: daysToCheck(run, type: type), index: 0, next: next)
    }

    /// Settles the type when every pending deletion is accounted for or every day it may be in is checked;
    /// otherwise returns the days still to check, those most deletions point to first.
    private func daysToCheck(_ run: MaintenanceRun, type: HKSampleType) -> [Int] {
        let store = run.store
        let target = deletionTargetDay()
        guard var ids = store.pendingDeletions()[type.identifier] else { return [] }
        let state = store.state(type.identifier, targetDay: target)
        let exhaustive = ids.count <= OpenWearablesHealthSDK.deletionMatchLimit
        var matches: [Int: Int] = [:]
        var unmatched: [UUID] = []
        for id in exhaustive ? Array(ids) : Array(ids.prefix(OpenWearablesHealthSDK.deletionMatchLimit)) {
            let days = state.days(containing: id)
            if days.isEmpty { unmatched.append(id) }
            days.forEach { matches[$0, default: 0] += 1 }
        }
        if exhaustive, state.isReady, !unmatched.isEmpty, (state.progress?.accounted ?? 0) == 0 {
            run.deletionsUnresolved += unmatched.count
            run.notFoundByType[type.identifier, default: 0] += unmatched.count
            store.removePending(type.identifier, ids: unmatched)
            ids.subtract(unmatched)
            logDiagnostic("\(shortTypeName(type.identifier)): \(unmatched.count) deletions not in the day filters, ignored")
        }
        guard !ids.isEmpty else {
            store.update(type.identifier, targetDay: target) { $0.progress = nil }
            return []
        }

        let progress = state.progress(for: ids)
        let candidates = exhaustive ? Set(matches.keys) : Set(state.days.keys).union((state.retired ?? [:]).keys)
        let remaining = candidates.subtracting(progress.checkedDays)
        if progress.accounted == ids.count || (remaining.isEmpty && state.isReady) {
            settleDeletions(run, type: type, ids: ids)
            return []
        }
        store.update(type.identifier, targetDay: target) { $0.progress = progress }
        return remaining.sorted { (matches[$0] ?? 0, $0) > (matches[$1] ?? 0, $1) }
    }

    /// Progress goes to disk before the deletions leave, so a kill in between only checks them again.
    private func settleDeletions(_ run: MaintenanceRun, type: HKSampleType, ids: Set<UUID>) {
        let store = run.store
        store.update(type.identifier, targetDay: deletionTargetDay()) { $0.progress = nil }
        store.flush()
        store.removePending(type.identifier, ids: Array(ids))
        run.deletionsResolved += ids.count
    }

    /// Reads a day, then asks HealthKit what changed since the sync. A day whose exact filter shows nothing
    /// missing is not sent; any other day is resent whole. New deletions end the type for this run.
    private func checkDays(_ run: MaintenanceRun, type: HKSampleType, days: [Int], index: Int, next: @escaping () -> Void) {
        guard index < days.count else {
            if !days.isEmpty { _ = daysToCheck(run, type: type) }
            next()
            return
        }
        guard hasMaintenanceTime(run) else { next(); return }
        let day = days[index]
        let store = run.store
        let typeId = type.identifier
        let checkNext = { [weak self] in
            guard let self = self else { next(); return }
            self.checkDays(run, type: type, days: days, index: index + 1, next: next)
        }

        readSamples(type: type, from: DeletionDay.start(day), to: DeletionDay.start(day + 1)) { [weak self] samples in
            guard let self = self else { next(); return }
            guard self.hasMaintenanceTime(run), let samples = samples else { next(); return }
            self.changesSinceSync(type: type) { [weak self] changes in
                guard let self = self else { next(); return }
                if let deleted = changes?.deleted, !deleted.isEmpty {
                    store.addPending(typeId, ids: deleted)
                    next()
                    return
                }
                guard self.hasMaintenanceTime(run) else { next(); return }
                let target = self.deletionTargetDay()
                let ids = samples.map(\.uuid)
                let check = store.state(typeId, targetDay: target).check(day: day, present: ids, addedSinceSync: changes?.added)
                run.daysChecked += 1
                if check == .clean {
                    store.update(typeId, targetDay: target) { $0.progress?.checkedDays.insert(day) }
                    checkNext()
                    return
                }
                self.resendDay(run, type: type, day: day, samples: samples, check: check) { [weak self] ok in
                    guard let self = self else { next(); return }
                    guard ok else { checkNext(); return }
                    let today = DeletionDay.number(Date())
                    store.update(typeId, targetDay: self.deletionTargetDay()) { state in
                        state.replaceDay(day, ids: ids, today: today)
                        state.progress?.checkedDays.insert(day)
                        if case .missing(let count) = check { state.progress?.accounted += count }
                    }
                    store.flush()
                    run.daysResent += 1
                    let accounted = store.state(typeId, targetDay: target).progress?.accounted ?? 0
                    if let pending = store.pendingDeletions()[typeId], accounted == pending.count {
                        self.settleDeletions(run, type: type, ids: pending)
                        next()
                        return
                    }
                    checkNext()
                }
            }
        }
    }

    private func resendDay(
        _ run: MaintenanceRun, type: HKSampleType, day: Int, samples: [HKSample], check: DayCheck,
        completion: @escaping (Bool) -> Void
    ) {
        guard let credential = authCredential else { completion(false); return }
        let dayStart = DeletionDay.start(day)
        let rangeStart = max(dayStart, syncStartDate() ?? dayStart)
        let rangeEnd = DeletionDay.start(day + 1)
        let sent = samples.filter { $0.startDate >= rangeStart }

        var payload = buildCombinedPayload(samples: sent)
        var data = payload["data"] as? [String: Any] ?? [:]
        data["replaceRanges"] = [OpenWearablesHealthSDK.replaceRange(type: type, start: rangeStart, end: rangeEnd)]
        payload["data"] = data
        let context = SyncRequestContext(inBackground: backgroundTimeRemainingIfInBackground() != nil, trigger: run.trigger)
        let missing: String
        if case .missing(let count) = check { missing = "\(count) missing" } else { missing = "missing unknown" }
        logDiagnostic("  \(shortTypeName(type.identifier)): resending \(sent.count) samples of day \(OpenWearablesHealthSDK.dayLabel(day)), \(missing)")

        uploadCombinedPayload(
            payload: payload, endpoint: run.endpoint, credential: credential,
            generation: run.generation, syncContext: context, completion: completion
        )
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
            let ids = pending[type.identifier] ?? []
            let state = releaseRetiredIfReported(type, store: store, targetDay: target, hasPending: !ids.isEmpty)
            let owed = Set(ids.flatMap { state.days(containing: $0) })
            return state.days
                .filter { $0.value.isOverfull && !owed.contains($0.key) && state.retired?[$0.key] == nil }
                .map { (type, $0.key) }
        }
        rebuildDays(run, days: overfull, index: 0, completion: completion)
    }

    /// Drops the filters kept from before a rebuild once a query after it has reported every deletion.
    internal func releaseRetiredIfReported(_ type: HKSampleType, store: DeletionIndexStore, targetDay: Int, hasPending: Bool) -> DeletionIndexState {
        var state = store.state(type.identifier, targetDay: targetDay)
        if !hasPending, state.retired != nil, deletionQuerySucceeded(type) {
            store.update(type.identifier, targetDay: targetDay) { $0.retired = nil }
            state.retired = nil
        }
        return state
    }

    internal func storeRebuiltDay(_ type: HKSampleType, day: Int, ids: [UUID], store: DeletionIndexStore) {
        let today = DeletionDay.number(Date())
        store.update(type.identifier, targetDay: deletionTargetDay()) { state in
            state.rebuildDay(day, ids: ids, today: today)
        }
        setDeletionQuerySucceeded(type, false)
    }

    private func rebuildDays(_ run: MaintenanceRun, days: [(HKSampleType, Int)], index: Int, completion: @escaping () -> Void) {
        guard index < days.count, hasMaintenanceTime(run) else { completion(); return }
        let (type, day) = days[index]
        readSamples(type: type, from: DeletionDay.start(day), to: DeletionDay.start(day + 1)) { [weak self] samples in
            guard let self = self else { completion(); return }
            guard !self.isSyncCancelled(generation: run.generation), let samples = samples else { completion(); return }
            self.storeRebuiltDay(type, day: day, ids: samples.map(\.uuid), store: run.store)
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

    /// Samples added and deleted since the last sync, by the sync's own query; nil without an anchor.
    private func changesSinceSync(type: HKSampleType, completion: @escaping ((added: Set<UUID>, deleted: [UUID])?) -> Void) {
        guard let anchor = loadAnchor(for: type) else { completion(nil); return }
        let predicate = syncStartDate().map { HKQuery.predicateForSamples(withStart: $0, end: nil, options: []) }
        let query = HKAnchoredObjectQuery(type: type, predicate: predicate, anchor: anchor, limit: HKObjectQueryNoLimit) {
            _, samples, deleted, _, error in
            guard error == nil else { completion(nil); return }
            completion((Set((samples ?? []).map(\.uuid)), (deleted ?? []).map(\.uuid)))
        }
        healthStore.execute(query)
    }
}
