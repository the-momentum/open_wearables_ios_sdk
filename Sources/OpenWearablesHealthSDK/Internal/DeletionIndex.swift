import Foundation

/// Bloom filter over the sample ids of one type on one UTC day.
internal struct DayBloom: Equatable {
    private(set) var bits: [UInt8]
    let hashCount: Int
    let capacity: Int
    private(set) var count: Int

    init(capacity: Int, falsePositiveRate: Double = 0.01) {
        let n = Double(max(capacity, 1))
        let m = max(64, Int((-n * log(falsePositiveRate) / (log(2.0) * log(2.0))).rounded(.up)))
        self.bits = [UInt8](repeating: 0, count: (m + 7) / 8)
        self.hashCount = max(1, Int((Double(m) / n * log(2.0)).rounded()))
        self.capacity = max(capacity, 1)
        self.count = 0
    }

    var bitCount: Int { bits.count * 8 }
    var isOverfull: Bool { count > capacity }

    mutating func insert(_ id: UUID) {
        for i in positions(id) { bits[i >> 3] |= UInt8(1) << UInt8(i & 7) }
        count += 1
    }

    func mightContain(_ id: UUID) -> Bool {
        positions(id).allSatisfy { bits[$0 >> 3] & (UInt8(1) << UInt8($0 & 7)) != 0 }
    }

    private func positions(_ id: UUID) -> [Int] {
        let (h1, h2) = DayBloom.hashes(id)
        let m = UInt64(bitCount)
        return (0..<hashCount).map { Int((h1 &+ UInt64($0) &* h2) % m) }
    }

    /// UUID v4 halves carry fixed version and variant bits, so each half is mixed before double hashing.
    static func hashes(_ id: UUID) -> (UInt64, UInt64) {
        let u = id.uuid
        let hi = [u.0, u.1, u.2, u.3, u.4, u.5, u.6, u.7].reduce(UInt64(0)) { $0 << 8 | UInt64($1) }
        let lo = [u.8, u.9, u.10, u.11, u.12, u.13, u.14, u.15].reduce(UInt64(0)) { $0 << 8 | UInt64($1) }
        return (splitMix(hi), splitMix(lo) | 1)
    }

    private static func splitMix(_ value: UInt64) -> UInt64 {
        var z = value &+ 0x9E37_79B9_7F4A_7C15
        z = (z ^ (z >> 30)) &* 0xBF58_476D_1CE4_E5B9
        z = (z ^ (z >> 27)) &* 0x94D0_49BB_1331_11EB
        return z ^ (z >> 31)
    }
}

extension DayBloom: Codable {
    private enum CodingKeys: String, CodingKey { case bits, hashCount, capacity, count }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        bits = [UInt8](try c.decode(Data.self, forKey: .bits))
        hashCount = try c.decode(Int.self, forKey: .hashCount)
        capacity = try c.decode(Int.self, forKey: .capacity)
        count = try c.decode(Int.self, forKey: .count)
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        try c.encode(Data(bits), forKey: .bits)
        try c.encode(hashCount, forKey: .hashCount)
        try c.encode(capacity, forKey: .capacity)
        try c.encode(count, forKey: .count)
    }
}

/// Day filters of one type. Days from `frontierDay` on are covered: the build has read them from HealthKit and
/// synced samples are added to them. The build walks back from today until it reaches `targetDay`.
internal struct DeletionIndexState: Codable, Equatable {
    var days: [Int: DayBloom] = [:]
    var frontierDay: Int?
    var targetDay: Int
    /// What rebuilt days held before, until the deletions reported since are resolved.
    var retired: [Int: DayBloom]?

    var isReady: Bool { frontierDay.map { $0 <= targetDay } ?? false }

    func covers(day: Int) -> Bool {
        guard let frontierDay = frontierDay else { return false }
        return day >= frontierDay && day >= targetDay
    }

    func days(containing id: UUID) -> [Int] {
        let filters = Array(days) + Array(retired ?? [:])
        return Set(filters.compactMap { $0.value.mightContain(id) ? $0.key : nil }).sorted()
    }

    static func capacity(forSamples count: Int, day: Int, today: Int) -> Int {
        day >= today - 1 ? max(count * 2, 512) : max(count + count / 4, 32)
    }

    mutating func insert(_ id: UUID, day: Int, today: Int) {
        guard covers(day: day) else { return }
        if days[day] == nil {
            days[day] = DayBloom(capacity: DeletionIndexState.capacity(forSamples: 0, day: day, today: today))
        }
        days[day]?.insert(id)
    }

    mutating func replaceDay(_ day: Int, ids: [UUID], today: Int) {
        retired?[day] = nil
        guard !ids.isEmpty else { days[day] = nil; return }
        var bloom = DayBloom(capacity: DeletionIndexState.capacity(forSamples: ids.count, day: day, today: today))
        ids.forEach { bloom.insert($0) }
        days[day] = bloom
    }

    /// A sample deleted between the sync's anchored query and this read is only in the old filter, so it is kept.
    mutating func rebuildDay(_ day: Int, ids: [UUID], today: Int) {
        let old = days[day]
        replaceDay(day, ids: ids, today: today)
        if let old = old { retired = (retired ?? [:]).merging([day: old]) { kept, _ in kept } }
    }

    /// Moves the build target. Days older than the target are dropped; a target further back reopens the build.
    mutating func retarget(to day: Int) {
        if let frontier = frontierDay, frontier < day { frontierDay = day }
        targetDay = day
        days = days.filter { $0.key >= day }
        retired = retired?.filter { $0.key >= day }
    }

    var byteCount: Int { (Array(days.values) + Array((retired ?? [:]).values)).reduce(0) { $0 + $1.bits.count } }
}

internal enum DeletionDay {
    static let seconds: TimeInterval = 86_400

    static func number(_ date: Date) -> Int { Int((date.timeIntervalSince1970 / seconds).rounded(.down)) }
    static func start(_ day: Int) -> Date { Date(timeIntervalSince1970: Double(day) * seconds) }
}

/// On-disk day filters and the deletions still waiting for their day, for one user.
internal final class DeletionIndexStore {
    let directory: URL
    private let lock = NSLock()
    private var states: [String: DeletionIndexState] = [:]
    private var dirty: Set<String> = []
    private var pending: [String: Set<UUID>]?
    private var pendingUnsaved = false

    init(directory: URL) {
        self.directory = directory
    }

    private func stateURL(_ typeIdentifier: String) -> URL {
        directory.appendingPathComponent("\(typeIdentifier).plist")
    }

    private var pendingURL: URL { directory.appendingPathComponent("pending.json") }

    func state(_ typeIdentifier: String, targetDay: Int) -> DeletionIndexState {
        lock.lock(); defer { lock.unlock() }
        return loadedState(typeIdentifier, targetDay: targetDay)
    }

    private func loadedState(_ typeIdentifier: String, targetDay: Int) -> DeletionIndexState {
        if var cached = states[typeIdentifier] {
            if cached.targetDay != targetDay {
                cached.retarget(to: targetDay)
                states[typeIdentifier] = cached
                dirty.insert(typeIdentifier)
            }
            return cached
        }
        var state = DeletionIndexState(targetDay: targetDay)
        if let data = try? Data(contentsOf: stateURL(typeIdentifier)),
           let decoded = try? PropertyListDecoder().decode(DeletionIndexState.self, from: data) {
            state = decoded
            if state.targetDay != targetDay {
                state.retarget(to: targetDay)
                dirty.insert(typeIdentifier)
            }
        }
        states[typeIdentifier] = state
        return state
    }

    func update(_ typeIdentifier: String, targetDay: Int, _ body: (inout DeletionIndexState) -> Void) {
        lock.lock(); defer { lock.unlock() }
        var state = loadedState(typeIdentifier, targetDay: targetDay)
        body(&state)
        states[typeIdentifier] = state
        dirty.insert(typeIdentifier)
    }

    func flush() {
        lock.lock(); defer { lock.unlock() }
        if pendingUnsaved, let value = pending { savePending(value) }
        guard !dirty.isEmpty else { return }
        try? FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        let encoder = PropertyListEncoder()
        encoder.outputFormat = .binary
        for typeIdentifier in dirty {
            guard let state = states[typeIdentifier], let data = try? encoder.encode(state),
                  (try? data.write(to: stateURL(typeIdentifier), options: .atomic)) != nil else { continue }
            dirty.remove(typeIdentifier)
        }
    }

    /// Size of the saved filter files of all types together.
    func filesByteCount() -> Int {
        let urls = (try? FileManager.default.contentsOfDirectory(at: directory, includingPropertiesForKeys: [.fileSizeKey])) ?? []
        return urls.filter { $0.pathExtension == "plist" }
            .reduce(0) { $0 + ((try? $1.resourceValues(forKeys: [.fileSizeKey]).fileSize) ?? 0) }
    }

    // MARK: - Pending deletions

    private func loadedPending() -> [String: Set<UUID>] {
        if let pending = pending { return pending }
        var loaded: [String: Set<UUID>] = [:]
        if let data = try? Data(contentsOf: pendingURL),
           let decoded = try? JSONDecoder().decode([String: [String]].self, from: data) {
            for (type, ids) in decoded {
                loaded[type] = Set(ids.compactMap(UUID.init(uuidString:)))
            }
        }
        pending = loaded
        return loaded
    }

    @discardableResult
    private func savePending(_ value: [String: Set<UUID>]) -> Bool {
        pending = value
        let encoded = value.filter { !$0.value.isEmpty }.mapValues { $0.map(\.uuidString).sorted() }
        try? FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        pendingUnsaved = (try? JSONEncoder().encode(encoded).write(to: pendingURL, options: .atomic)) == nil
        return !pendingUnsaved
    }

    /// False when the file could not be written; the deletions stay in memory and the next write saves them.
    @discardableResult
    func addPending(_ typeIdentifier: String, ids: [UUID]) -> Bool {
        guard !ids.isEmpty else { return true }
        lock.lock(); defer { lock.unlock() }
        var value = loadedPending()
        value[typeIdentifier, default: []].formUnion(ids)
        return savePending(value)
    }

    func removePending(_ typeIdentifier: String, ids: [UUID]) {
        guard !ids.isEmpty else { return }
        lock.lock(); defer { lock.unlock() }
        var value = loadedPending()
        value[typeIdentifier]?.subtract(ids)
        savePending(value)
    }

    /// Pending deletions held only in memory, lost if the app is killed before a write succeeds.
    func unsavedPendingCount() -> Int {
        lock.lock(); defer { lock.unlock() }
        return pendingUnsaved ? loadedPending().values.reduce(0) { $0 + $1.count } : 0
    }

    func pendingDeletions() -> [String: Set<UUID>] {
        lock.lock(); defer { lock.unlock() }
        return loadedPending().filter { !$0.value.isEmpty }
    }

    func clear() {
        lock.lock(); defer { lock.unlock() }
        states.removeAll()
        dirty.removeAll()
        pending = nil
        try? FileManager.default.removeItem(at: directory)
    }
}
