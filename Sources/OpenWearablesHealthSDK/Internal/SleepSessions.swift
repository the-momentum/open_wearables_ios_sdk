import Foundation
import HealthKit

/// Apple Watch sleep goes out as whole sessions, every sample with the session's `parentId`.
/// The Watch writes a session in one go when sleep tracking ends, so the backend can save it
/// at once instead of waiting for the rest of the night.
extension OpenWearablesHealthSDK {

    /// Samples of one writer further apart than this belong to separate sessions.
    static let sleepSessionGap: TimeInterval = 5 * 60
    /// Window read around a round's samples, longer than any session.
    static let sleepSessionReach: TimeInterval = 24 * 3600
    /// How long a sent session is remembered, so a later sync does not send it again.
    static let sentSleepSessionRetention: TimeInterval = 14 * 24 * 3600

    struct SleepSessionRound {
        /// The round's samples, with Watch sleep replaced by the whole sessions not sent yet.
        let samples: [HKSample]
        let parentIds: [UUID: String]
        /// Sessions in `samples`, keyed "parentId/sample count", with their end.
        let sessions: [String: Date]
    }

    internal func sentSleepSessionsKey() -> String {
        "sleepSessionsSent.\(userKey())"
    }

    internal func sentSleepSessionKeys() -> Set<String> {
        Set((defaults.dictionary(forKey: sentSleepSessionsKey()) ?? [:]).keys)
    }

    internal func rememberSentSleepSessions(_ sessions: [String: Date], now: Date = Date()) {
        guard !sessions.isEmpty else { return }
        let cutoff = now.addingTimeInterval(-Self.sentSleepSessionRetention).timeIntervalSince1970
        var sent = (defaults.dictionary(forKey: sentSleepSessionsKey()) as? [String: Double] ?? [:])
            .filter { $0.value >= cutoff }
        for (key, end) in sessions where end.timeIntervalSince1970 >= cutoff {
            sent[key] = end.timeIntervalSince1970
        }
        defaults.set(sent, forKey: sentSleepSessionsKey())
    }

    internal func isWatchSleep(_ sample: HKSample) -> Bool {
        guard let category = sample as? HKCategorySample,
              category.categoryType.identifier == HKCategoryTypeIdentifier.sleepAnalysis.rawValue else {
            return false
        }
        let revision = category.sourceRevision
        return revision.source.bundleIdentifier.hasPrefix(Self.appleOwnSourcePrefix)
            && (revision.productType?.lowercased().contains("watch") ?? false)
    }

    /// Reads the whole sessions of the round's Watch sleep. On a failed read the round goes out
    /// as it is, without `parentId`.
    internal func expandWatchSleepSessions(
        in samples: [HKSample], alreadySent: Set<String>,
        completion: @escaping (SleepSessionRound) -> Void
    ) {
        let unchanged = SleepSessionRound(samples: samples, parentIds: [:], sessions: [:])
        let watchSleep = samples.filter(isWatchSleep)
        guard let first = watchSleep.map(\.startDate).min(),
              let last = watchSleep.map(\.endDate).max(),
              let type = HKObjectType.categoryType(forIdentifier: .sleepAnalysis) else {
            completion(unchanged)
            return
        }

        let predicate = NSCompoundPredicate(andPredicateWithSubpredicates: [
            HKQuery.predicateForSamples(
                withStart: first.addingTimeInterval(-Self.sleepSessionReach),
                end: last.addingTimeInterval(Self.sleepSessionReach),
                options: []
            ),
            HKQuery.predicateForObjects(from: Set(watchSleep.map { $0.sourceRevision.source })),
        ])
        let query = HKSampleQuery(
            sampleType: type, predicate: predicate, limit: HKObjectQueryNoLimit, sortDescriptors: nil
        ) { [weak self] _, results, error in
            guard let self = self, error == nil else {
                self?.logMessage("sleep: sessions not read (\(error?.localizedDescription ?? "")), sent as samples")
                completion(unchanged)
                return
            }
            let round = self.wholeSleepSessions(
                round: samples, read: (results ?? []).filter(self.isWatchSleep), alreadySent: alreadySent
            )
            self.logMessage("sleep: \(round.sessions.count) Watch sessions, \(round.parentIds.count) samples")
            completion(round)
        }
        healthStore.execute(query)
    }

    /// Groups `read` into sessions per writer and puts each Watch sleep sample of `round` back as
    /// its whole session. A session in `alreadySent` is left out; a sample missing from `read`
    /// (deleted since) goes out alone, as before.
    internal func wholeSleepSessions(
        round: [HKSample], read: [HKSample], alreadySent: Set<String>
    ) -> SleepSessionRound {
        var sessionOf: [UUID: [HKSample]] = [:]
        for writerSamples in Dictionary(grouping: read, by: { $0.sourceRevision.source.bundleIdentifier }).values {
            let ordered = writerSamples.sorted {
                ($0.startDate, $0.uuid.uuidString) < ($1.startDate, $1.uuid.uuidString)
            }
            var sessions: [[HKSample]] = []
            var sessionEnd = Date.distantPast
            for sample in ordered {
                if sessions.isEmpty || sample.startDate.timeIntervalSince(sessionEnd) > Self.sleepSessionGap {
                    sessions.append([])
                    sessionEnd = sample.endDate
                }
                sessions[sessions.count - 1].append(sample)
                sessionEnd = max(sessionEnd, sample.endDate)
            }
            for session in sessions {
                for sample in session { sessionOf[sample.uuid] = session }
            }
        }

        var samples: [HKSample] = []
        var parentIds: [UUID: String] = [:]
        var sessions: [String: Date] = [:]
        for sample in round {
            guard isWatchSleep(sample), let session = sessionOf[sample.uuid] else {
                samples.append(sample)
                continue
            }
            let parentId = session[0].uuid.uuidString
            let key = "\(parentId)/\(session.count)"
            if alreadySent.contains(key) || sessions[key] != nil { continue }
            samples.append(contentsOf: session)
            for member in session { parentIds[member.uuid] = parentId }
            sessions[key] = session.map(\.endDate).max()
        }
        return SleepSessionRound(samples: samples, parentIds: parentIds, sessions: sessions)
    }
}
