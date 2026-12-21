import XCTest
import HealthKit
@testable import OpenWearablesHealthSDK

final class ZoneOffsetTests: XCTestCase {
    private func stepOffset(at date: Date, zone: String? = nil) throws -> String {
        let sample = HKQuantitySample(
            type: HKQuantityType(.stepCount),
            quantity: HKQuantity(unit: .count(), doubleValue: 1),
            start: date,
            end: date.addingTimeInterval(60),
            metadata: zone.map { [HKMetadataKeyTimeZone: $0] }
        )
        let payload = OpenWearablesHealthSDK.shared.buildCombinedPayload(samples: [sample])
        let data = try XCTUnwrap(payload["data"] as? [String: Any])
        let records = try XCTUnwrap(data["records"] as? [[String: Any]])
        return try XCTUnwrap(records.first?["zoneOffset"] as? String)
    }

    func testMissingMetadataUsesDeviceOffsetAtSampleDate() throws {
        for timestamp in ["2025-01-01T23:30:00Z", "2025-07-01T22:30:00Z"] {
            let date = try XCTUnwrap(ISO8601DateFormatter().date(from: timestamp))
            let formatter = DateFormatter()
            formatter.locale = Locale(identifier: "en_US_POSIX")
            formatter.timeZone = .current
            formatter.dateFormat = "xxx"
            XCTAssertEqual(try stepOffset(at: date), formatter.string(from: date))
        }
    }

    func testExplicitZoneUsesItsOwnDaylightSavingRules() throws {
        let winter = try XCTUnwrap(ISO8601DateFormatter().date(from: "2025-01-01T23:30:00Z"))
        let summer = try XCTUnwrap(ISO8601DateFormatter().date(from: "2025-07-01T22:30:00Z"))
        XCTAssertEqual(try stepOffset(at: winter, zone: "Europe/Berlin"), "+01:00")
        XCTAssertEqual(try stepOffset(at: summer, zone: "Europe/Berlin"), "+02:00")
        XCTAssertEqual(try stepOffset(at: summer, zone: "America/St_Johns"), "-02:30")
    }
}
