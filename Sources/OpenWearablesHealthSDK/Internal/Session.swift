import Foundation
import HealthKit

/// Progress tracking per data type - memory efficient
struct TypeSyncProgress: Codable {
    let typeIdentifier: String
    var sentCount: Int
    var isComplete: Bool
    var pendingAnchorData: Data?
    var pendingOlderThan: Date?
}

/// Lightweight sync state - tracks progress per type instead of all UUIDs
struct SyncState: Codable {
    let userKey: String
    let fullExport: Bool
    let createdAt: Date
    
    var typeProgress: [String: TypeSyncProgress]
    var totalSentCount: Int
    var completedTypes: Set<String>
    var currentTypeIndex: Int
    /// Stable for one historical or live run. Optional so a state file written
    /// before this field existed still decodes; the next attribution call fills it in.
    var sessionId: String?
    /// What the server already holds per type, read once when a full export starts after sign-in.
    var restoreWindows: [String: RestoreWindow]?

    var hasProgress: Bool {
        return totalSentCount > 0 || !completedTypes.isEmpty ||
            typeProgress.values.contains { $0.pendingOlderThan != nil }
    }
    
    /// What the backend `/sync` and `/logs` endpoints already accept.
    var syncType: String {
        fullExport ? "historical" : "live"
    }
}

extension OpenWearablesHealthSDK {
    
    // MARK: - Sync State File
    
    internal func syncStateDir() -> URL {
        return stateBaseDirectory().appendingPathComponent("health_sync_state", isDirectory: true)
    }
    
    internal func ensureSyncStateDir() {
        try? FileManager.default.createDirectory(at: syncStateDir(), withIntermediateDirectories: true)
    }
    
    internal func syncStateFilePath() -> URL {
        return syncStateDir().appendingPathComponent("state.json")
    }
    
    internal func anchorsFilePath() -> URL {
        return syncStateDir().appendingPathComponent("anchors.bin")
    }
    
    // MARK: - Save/Load Sync State
    
    internal func saveSyncState(_ state: SyncState) {
        ensureSyncStateDir()
        if let data = try? JSONEncoder().encode(state) {
            try? data.write(to: syncStateFilePath(), options: .atomic)
        }
    }
    
    internal func loadSyncState() -> SyncState? {
        guard let data = try? Data(contentsOf: syncStateFilePath()),
              let state = try? JSONDecoder().decode(SyncState.self, from: data) else {
            return nil
        }
        
        guard state.userKey == userKey() else {
            logMessage("Sync state for different user, clearing")
            clearSyncSession()
            return nil
        }
        
        return state
    }
    
    internal func updateTypeProgress(typeIdentifier: String, sentInChunk: Int, isComplete: Bool, anchorData: Data?, olderThan: Date? = nil) {
        guard var state = loadSyncState() else { return }
        
        var progress = state.typeProgress[typeIdentifier] ?? TypeSyncProgress(
            typeIdentifier: typeIdentifier,
            sentCount: 0,
            isComplete: false,
            pendingAnchorData: nil,
            pendingOlderThan: nil
        )
        
        progress.sentCount += sentInChunk
        progress.isComplete = isComplete
        if let anchorData = anchorData {
            progress.pendingAnchorData = anchorData
        }
        if let olderThan = olderThan {
            progress.pendingOlderThan = olderThan
        }
        
        state.typeProgress[typeIdentifier] = progress
        state.totalSentCount += sentInChunk
        
        if isComplete {
            state.completedTypes.insert(typeIdentifier)
            if let anchorData = progress.pendingAnchorData {
                saveAnchorData(anchorData, typeIdentifier: typeIdentifier, userKey: state.userKey)
            }
        }
        
        saveSyncState(state)
    }
    
    internal func updateCurrentTypeIndex(_ index: Int) {
        guard var state = loadSyncState() else { return }
        state.currentTypeIndex = index
        saveSyncState(state)
    }
    
    public func clearSyncSession() {
        try? FileManager.default.removeItem(at: syncStateFilePath())
        try? FileManager.default.removeItem(at: anchorsFilePath())
        logMessage("Cleared sync state")
    }
    
    // MARK: - Start New Sync State
    
    /// Session id and type the backend uses to group batches and log events into one
    /// `SyncRun`. Generates and persists an id if the on-disk state predates the field.
    internal func currentSyncAttribution() -> (sessionId: String, syncType: String)? {
        guard var state = loadSyncState() else { return nil }
        if let sessionId = state.sessionId, !sessionId.isEmpty {
            return (sessionId, state.syncType)
        }
        let sessionId = UUID().uuidString
        state.sessionId = sessionId
        saveSyncState(state)
        return (sessionId, state.syncType)
    }
    
    internal func startNewSyncState(fullExport: Bool, types: [HKSampleType], restoreWindows: [String: RestoreWindow]? = nil) -> SyncState {
        let state = SyncState(
            userKey: userKey(),
            fullExport: fullExport,
            createdAt: Date(),
            typeProgress: [:],
            totalSentCount: 0,
            completedTypes: [],
            currentTypeIndex: 0,
            sessionId: UUID().uuidString,
            restoreWindows: restoreWindows
        )
        
        saveSyncState(state)
        return state
    }
    
    // MARK: - Finalize Sync (mark complete)
    
    internal func finalizeSyncState() {
        guard let state = loadSyncState() else { return }
        
        if state.fullExport {
            let fullDoneKey = "fullDone.\(state.userKey)"
            defaults.set(true, forKey: fullDoneKey)
            defaults.set(false, forKey: "forceFull.\(state.userKey)")
            defaults.synchronize()
            logMessage("Marked full export complete")
        }
        
        logMessage("Sync complete: \(state.totalSentCount) samples across \(state.completedTypes.count) types")
        
        clearSyncSession()
    }
    
    // MARK: - Check for Resumable Session
    
    internal func hasResumableSyncSession() -> Bool {
        guard let state = loadSyncState() else { return false }
        return state.hasProgress
    }
    
    internal func shouldSyncType(_ typeIdentifier: String) -> Bool {
        guard let state = loadSyncState() else { return true }
        return !state.completedTypes.contains(typeIdentifier)
    }
    
    internal func getResumeTypeIndex() -> Int {
        guard let state = loadSyncState() else { return 0 }
        return state.currentTypeIndex
    }
    
    internal func getResumeCursors() -> (completedTypes: Set<String>, olderThanCursors: [String: Date], anchorDataCursors: [String: Data]) {
        guard let state = loadSyncState() else { return ([], [:], [:]) }
        var olderThanCursors: [String: Date] = [:]
        var anchorDataCursors: [String: Data] = [:]
        for (id, progress) in state.typeProgress {
            if !progress.isComplete {
                if let olderThan = progress.pendingOlderThan {
                    olderThanCursors[id] = olderThan
                }
                if let anchorData = progress.pendingAnchorData {
                    anchorDataCursors[id] = anchorData
                }
            }
        }
        return (state.completedTypes, olderThanCursors, anchorDataCursors)
    }
    
    // MARK: - Get Sync Status
    
    internal func getSyncStatusDict() -> [String: Any] {
        // Whether the initial full export (newest-first crawl of the whole history)
        // has ever completed for this user. False = historical sync still pending
        // or in progress; apps can use this to show a "keep the app open" hint.
        let initialExportDone = defaults.bool(forKey: fullDoneKey())
        
        if let state = loadSyncState() {
            return [
                "hasResumableSession": state.hasProgress,
                "sentCount": state.totalSentCount,
                "completedTypes": state.completedTypes.count,
                "isFullExport": state.fullExport,
                "initialExportDone": initialExportDone,
                "isSyncing": isSyncingVisible,
                "createdAt": ISO8601DateFormatter().string(from: state.createdAt)
            ]
        } else {
            return [
                "hasResumableSession": false,
                "sentCount": 0,
                "completedTypes": 0,
                "isFullExport": false,
                "initialExportDone": initialExportDone,
                "isSyncing": isSyncingVisible,
                "createdAt": NSNull()
            ]
        }
    }
    
    internal func loadSyncSession() -> SyncState? {
        return loadSyncState()
    }
}
