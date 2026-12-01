import XCTest
@testable import OpenWearablesHealthSDK

/// `requestAuthorization` used to answer `false` for every failure and drop the
/// error HealthKit returned, so an app could not tell a device without Health
/// from a rejected request.
final class AuthorizationFailureTests: XCTestCase {

    private struct RejectedRequest: LocalizedError {
        var errorDescription: String? { "Missing usage description" }
    }

    func testDescriptionCarriesTheHealthKitErrorText() {
        XCTAssertEqual(
            HealthAuthorizationError.requestFailed(underlying: RejectedRequest()).localizedDescription,
            "Missing usage description"
        )
        XCTAssertEqual(
            HealthAuthorizationError.healthDataUnavailable.localizedDescription,
            "HealthKit is not available on this device"
        )
    }

    func testDeviceWithoutHealthKitReportsUnavailable() {
        let failure = HealthAuthorizationError.from(
            healthDataAvailable: false, requestSucceeded: false, requestError: nil
        )

        guard case .healthDataUnavailable = failure else {
            return XCTFail("expected healthDataUnavailable, got \(String(describing: failure))")
        }
    }

    func testRejectedRequestKeepsTheErrorHealthKitReturned() {
        let failure = HealthAuthorizationError.from(
            healthDataAvailable: true, requestSucceeded: false, requestError: RejectedRequest()
        )

        guard case .requestFailed(let underlying) = failure else {
            return XCTFail("expected requestFailed, got \(String(describing: failure))")
        }
        XCTAssertTrue(underlying is RejectedRequest)
    }

    func testRejectedRequestWithoutAnErrorIsStillAFailure() {
        let failure = HealthAuthorizationError.from(
            healthDataAvailable: true, requestSucceeded: false, requestError: nil
        )

        guard case .requestFailed(let underlying) = failure else {
            return XCTFail("expected requestFailed, got \(String(describing: failure))")
        }
        XCTAssertNil(underlying)
    }

    func testShownPermissionSheetIsNotAFailure() {
        XCTAssertNil(
            HealthAuthorizationError.from(healthDataAvailable: true, requestSucceeded: true, requestError: nil)
        )
    }

    func testAnErrorNextToASuccessfulRequestIsIgnored() {
        XCTAssertNil(
            HealthAuthorizationError.from(
                healthDataAvailable: true, requestSucceeded: true, requestError: RejectedRequest()
            )
        )
    }
}
