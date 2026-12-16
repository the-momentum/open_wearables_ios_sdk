import Foundation
import HealthKit

extension OpenWearablesHealthSDK {

    /// What the server already holds per type, so an export after sign-in skips it.
    /// Empty on any failure: the export then sends everything, as before.
    internal func fetchRestoreWindows(types: [HKSampleType], completion: @escaping ([String: RestoreWindow]) -> Void) {
        guard let base = apiBaseUrl, let userId = userId, let credential = authCredential,
              let url = URL(string: "\(base)/sdk/users/\(userId)/sync/status?provider=apple") else {
            completion([:])
            return
        }
        var request = buildRequest(url: url, method: "GET", credential: credential, requestId: UUID().uuidString)
        request.timeoutInterval = 30
        foregroundSession.dataTask(with: request) { [weak self] data, response, error in
            guard let self = self else { completion([:]); return }
            let status = (response as? HTTPURLResponse)?.statusCode ?? 0
            guard error == nil, (200...299).contains(status), let data = data else {
                self.logMessage("Sync status: \(error?.localizedDescription ?? "HTTP \(status)"), exporting everything")
                completion([:])
                return
            }
            let windows = SyncRestore.windows(statusJSON: data, typeIdentifiers: types.map(\.identifier))
            self.logMessage("Sync status: \(windows.count)/\(types.count) types already on the server, skipping what it holds")
            completion(windows)
        }.resume()
    }
}

/// Span of one type the server already holds, trimmed by `SyncRestore.overlap` at both ends.
/// A full export reads down to `heldUntil`, then carries on from `heldFrom`.
struct RestoreWindow: Codable, Equatable {
    let heldFrom: Date
    let heldUntil: Date
}

/// Reads the backend's `sync/status` into the spans a full export after sign-in can skip.
enum SyncRestore {

    /// Re-sent at both ends of what the server already holds, for samples written late.
    static let overlap: TimeInterval = 2 * 24 * 60 * 60

    private struct HeldType {
        let sdkTypes: Set<String>
        let historicalSyncCompleted: Bool?
        let start: Date
        let end: Date
    }

    /// Per HealthKit type identifier, the span to skip. A type left out exports in full: the
    /// server holds none of it, or the server is too old to name the SDK's types (`sdkTypes`).
    static func windows(statusJSON: Data, typeIdentifiers: [String], overlap: TimeInterval = overlap) -> [String: RestoreWindow] {
        let held = parse(statusJSON)
        var windows: [String: RestoreWindow] = [:]
        for identifier in typeIdentifiers {
            if let window = windowFor(identifier, held: held, overlap: overlap) {
                windows[identifier] = window
            }
        }
        return windows
    }

    private static func windowFor(_ identifier: String, held: [HeldType], overlap: TimeInterval) -> RestoreWindow? {
        let matched = held.filter { $0.sdkTypes.contains(identifier) }
        guard !matched.isEmpty else { return nil }
        // Fed by other types too: its span may reach past this type's own unless the export finished.
        if matched.contains(where: { $0.sdkTypes != [identifier] && $0.historicalSyncCompleted != true }) {
            return nil
        }
        let from = matched.map(\.start).max()!.addingTimeInterval(overlap)
        let until = matched.map(\.end).min()!.addingTimeInterval(-overlap)
        return from < until ? RestoreWindow(heldFrom: from, heldUntil: until) : nil
    }

    private static func parse(_ data: Data) -> [HeldType] {
        guard let root = try? JSONSerialization.jsonObject(with: data) as? [String: Any],
              let dataTypes = root["dataTypes"] as? [[String: Any]] else { return [] }
        return dataTypes.compactMap { entry in
            guard let sdkTypes = entry["sdkTypes"] as? [String],
                  let covered = entry["coveredRange"] as? [String: Any],
                  let coveredStart = date(covered["startDate"]),
                  let coveredEnd = date(covered["endDate"]) else { return nil }
            let exportedStart = (entry["exportedRange"] as? [String: Any]).flatMap { date($0["startDate"]) }
            return HeldType(
                sdkTypes: Set(sdkTypes),
                historicalSyncCompleted: entry["historicalSyncCompleted"] as? Bool,
                // The latest export may not have got as far back as older data reaches.
                start: max(coveredStart, exportedStart ?? coveredStart),
                end: coveredEnd
            )
        }
    }

    private static func date(_ value: Any?) -> Date? {
        guard let string = value as? String else { return nil }
        let withFraction = ISO8601DateFormatter()
        withFraction.formatOptions = [.withInternetDateTime, .withFractionalSeconds]
        return withFraction.date(from: string) ?? ISO8601DateFormatter().date(from: string)
    }
}
