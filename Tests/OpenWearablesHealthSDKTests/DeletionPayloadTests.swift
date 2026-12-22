import XCTest
import HealthKit
@testable import OpenWearablesHealthSDK

/// Food and water items deleted in HealthKit are sent by id and type, so the backend can remove them. An edited
/// item comes back under a new id, so without its deletion the old one would stay and the day would overcount.
final class DeletionPayloadTests: XCTestCase {

    private let energy = HKQuantityType.quantityType(forIdentifier: .dietaryEnergyConsumed)!
    private let water = HKQuantityType.quantityType(forIdentifier: .dietaryWater)!
    private let heartRate = HKQuantityType.quantityType(forIdentifier: .heartRate)!

    private func data(_ payload: [String: Any]) -> [String: Any] {
        payload["data"] as? [String: Any] ?? [:]
    }

    private func roundResult(_ type: HKSampleType, deletedIds: [UUID]) -> OpenWearablesHealthSDK.TypeRoundResult {
        OpenWearablesHealthSDK.TypeRoundResult(
            type: type, samples: [], count: 0, nextOlderThan: nil, newAnchor: nil, anchorData: nil, isDone: true,
            deletions: OpenWearablesHealthSDK.deletionEntries(type: type, ids: deletedIds)
        )
    }

    func testEveryQuantityTypeHasExactlyOneDeletionPath() {
        let quantityTypes = HealthDataType.allCases.compactMap { $0.toHKSampleType() as? HKQuantityType }
        XCTAssertFalse(quantityTypes.isEmpty)
        for type in quantityTypes {
            XCTAssertNotEqual(
                OpenWearablesHealthSDK.sendsDeletedIds(type), OpenWearablesHealthSDK.replacesDaysOnDeletion(type), type.identifier
            )
        }
        XCTAssertTrue(OpenWearablesHealthSDK.sendsDeletedIds(energy))
        XCTAssertTrue(OpenWearablesHealthSDK.sendsDeletedIds(water))
        XCTAssertFalse(OpenWearablesHealthSDK.sendsDeletedIds(HKObjectType.correlationType(forIdentifier: .food)!))
    }

    func testDeletedItemsAreSentWithTheirType() {
        withIsolatedSDK { sdk, _ in
            let id = UUID()
            let payload = sdk.buildCombinedPayload(
                samples: [], deletions: OpenWearablesHealthSDK.deletionEntries(type: energy, ids: [id])
            )

            let deletions = data(payload)["deletions"] as? [[String: String]]
            XCTAssertEqual(deletions ?? [], [["id": id.uuidString, "type": energy.identifier]])
        }
    }

    func testDeletionsOfOtherTypesAreNotSentById() {
        withIsolatedSDK { sdk, _ in
            let payload = sdk.buildCombinedPayload(
                samples: [], deletions: OpenWearablesHealthSDK.deletionEntries(type: heartRate, ids: [UUID()])
            )

            XCTAssertNil(data(payload)["deletions"])
        }
        XCTAssertFalse(roundResult(heartRate, deletedIds: [UUID()]).hasPayload)
    }

    func testPayloadWithoutDeletionsLeavesTheKeyOut() {
        withIsolatedSDK { sdk, _ in
            XCTAssertNil(data(sdk.buildCombinedPayload(samples: []))["deletions"])
        }
    }

    func testAChunkOfOnlyDeletionsThatIsNotTheLastLeavesASessionToResume() {
        withIsolatedSDK { sdk, _ in
            _ = sdk.startNewSyncState(fullExport: false, types: [water])
            XCTAssertFalse(sdk.hasResumableSyncSession())

            sdk.updateTypeProgress(
                typeIdentifier: water.identifier, sentInChunk: 0, isComplete: false, anchorData: Data([1])
            )

            XCTAssertTrue(sdk.hasResumableSyncSession())
        }
    }

    func testAChunkWithOnlyDeletionsHasAPayload() {
        XCTAssertTrue(roundResult(water, deletedIds: [UUID()]).hasPayload)
        XCTAssertFalse(roundResult(water, deletedIds: []).hasPayload)
    }
}
