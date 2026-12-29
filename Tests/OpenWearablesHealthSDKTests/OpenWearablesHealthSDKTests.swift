import CoreLocation
import XCTest
import HealthKit
@testable import OpenWearablesHealthSDK

final class OpenWearablesHealthSDKTests: XCTestCase {
    
    func testSharedInstanceExists() {
        let sdk = OpenWearablesHealthSDK.shared
        XCTAssertNotNil(sdk)
    }
    
    func testConfigureSetsHost() {
        let sdk = OpenWearablesHealthSDK.shared
        sdk.configure(host: "https://test.example.com")
        // Verify the SDK is configured (host is internal, so we check via credentials)
        let credentials = sdk.getStoredCredentials()
        XCTAssertEqual(credentials["host"] as? String, "https://test.example.com")
    }
    
    func testIsSessionValidWithoutSignIn() {
        let sdk = OpenWearablesHealthSDK.shared
        // Without sign in, session should not be valid (unless prior state exists)
        // This is a basic sanity check
        XCTAssertNotNil(sdk.isSessionValid)
    }
    
    func testGetSyncStatusReturnsValidStructure() {
        let sdk = OpenWearablesHealthSDK.shared
        let status = sdk.getSyncStatus()
        XCTAssertNotNil(status["hasResumableSession"])
        XCTAssertNotNil(status["sentCount"])
        XCTAssertNotNil(status["completedTypes"])
        XCTAssertNotNil(status["isFullExport"])
    }
    
    func testSyncShouldAdvanceOnlyOn2xx() {
        XCTAssertTrue(OpenWearablesHealthSDK.syncShouldAdvance(afterHTTPStatus: 200))
        XCTAssertTrue(OpenWearablesHealthSDK.syncShouldAdvance(afterHTTPStatus: 201))
        XCTAssertFalse(OpenWearablesHealthSDK.syncShouldAdvance(afterHTTPStatus: 400))
        XCTAssertFalse(OpenWearablesHealthSDK.syncShouldAdvance(afterHTTPStatus: 401))
        XCTAssertFalse(OpenWearablesHealthSDK.syncShouldAdvance(afterHTTPStatus: 500))
        XCTAssertFalse(OpenWearablesHealthSDK.syncShouldAdvance(afterHTTPStatus: 0))
    }

    func testConfigureWithTokenRefreshURLPersistsOverride() {
        let sdk = OpenWearablesHealthSDK.shared
        let refreshURL = "https://auth.example.com/v1/wearables/session"
        sdk.configure(host: "https://sync.example.com", tokenRefreshURL: refreshURL)

        XCTAssertEqual(OpenWearablesHealthSdkKeychain.getCustomRefreshUrl(), refreshURL)
        XCTAssertEqual(sdk.tokenRefreshEndpoint?.absoluteString, refreshURL)
        XCTAssertEqual(sdk.getStoredCredentials()["tokenRefreshURL"] as? String, refreshURL)
    }

    func testConfigureWithoutTokenRefreshURLClearsOverride() {
        let sdk = OpenWearablesHealthSDK.shared
        sdk.configure(
            host: "https://sync.example.com",
            tokenRefreshURL: "https://auth.example.com/refresh"
        )
        XCTAssertNotNil(OpenWearablesHealthSdkKeychain.getCustomRefreshUrl())

        sdk.configure(host: "https://sync.example.com")
        XCTAssertNil(OpenWearablesHealthSdkKeychain.getCustomRefreshUrl())
        XCTAssertEqual(
            sdk.tokenRefreshEndpoint?.absoluteString,
            "https://sync.example.com/api/v1/token/refresh"
        )
    }

    func testConfigureTreatsBlankTokenRefreshURLAsDefault() {
        let sdk = OpenWearablesHealthSDK.shared
        sdk.configure(
            host: "https://sync.example.com",
            tokenRefreshURL: "https://auth.example.com/refresh"
        )
        sdk.configure(host: "https://sync.example.com", tokenRefreshURL: "   ")
        XCTAssertNil(OpenWearablesHealthSdkKeychain.getCustomRefreshUrl())
        XCTAssertEqual(
            sdk.tokenRefreshEndpoint?.absoluteString,
            "https://sync.example.com/api/v1/token/refresh"
        )
    }

    func testAbsoluteHTTPURLRejectsRelativeAndNonHTTP() {
        XCTAssertNil(OpenWearablesHealthSDK.absoluteHTTPURL(from: "/token/refresh"))
        XCTAssertNil(OpenWearablesHealthSDK.absoluteHTTPURL(from: "token/refresh"))
        XCTAssertNil(OpenWearablesHealthSDK.absoluteHTTPURL(from: "ftp://auth.example.com/refresh"))
        XCTAssertEqual(
            OpenWearablesHealthSDK.absoluteHTTPURL(from: " https://auth.example.com/v1/refresh ")?.absoluteString,
            "https://auth.example.com/v1/refresh"
        )
    }

    func testWomensHealthTypesMapToHealthKit() {
        XCTAssertEqual(
            HealthDataType.basalBodyTemperature.toHKSampleType()?.identifier,
            HKQuantityTypeIdentifier.basalBodyTemperature.rawValue
        )
        XCTAssertEqual(
            HealthDataType.intermenstrualBleeding.toHKSampleType()?.identifier,
            HKCategoryTypeIdentifier.intermenstrualBleeding.rawValue
        )
        XCTAssertEqual(
            HealthDataType.progesteroneTestResult.toHKSampleType()?.identifier,
            HKCategoryTypeIdentifier.progesteroneTestResult.rawValue
        )
        XCTAssertEqual(
            HealthDataType.contraceptive.toHKSampleType()?.identifier,
            HKCategoryTypeIdentifier.contraceptive.rawValue
        )
        XCTAssertEqual(
            HealthDataType.pregnancy.toHKSampleType()?.identifier,
            HKCategoryTypeIdentifier.pregnancy.rawValue
        )
        XCTAssertEqual(
            HealthDataType.pregnancyTestResult.toHKSampleType()?.identifier,
            HKCategoryTypeIdentifier.pregnancyTestResult.rawValue
        )
        XCTAssertEqual(
            HealthDataType.lactation.toHKSampleType()?.identifier,
            HKCategoryTypeIdentifier.lactation.rawValue
        )

        if #available(iOS 16.0, *) {
            XCTAssertEqual(
                HealthDataType.infrequentMenstrualCycles.toHKSampleType()?.identifier,
                HKCategoryTypeIdentifier.infrequentMenstrualCycles.rawValue
            )
            XCTAssertEqual(
                HealthDataType.irregularMenstrualCycles.toHKSampleType()?.identifier,
                HKCategoryTypeIdentifier.irregularMenstrualCycles.rawValue
            )
            XCTAssertEqual(
                HealthDataType.persistentIntermenstrualBleeding.toHKSampleType()?.identifier,
                HKCategoryTypeIdentifier.persistentIntermenstrualBleeding.rawValue
            )
            XCTAssertEqual(
                HealthDataType.prolongedMenstrualPeriods.toHKSampleType()?.identifier,
                HKCategoryTypeIdentifier.prolongedMenstrualPeriods.rawValue
            )
        }

        if #available(iOS 18.0, *) {
            XCTAssertEqual(
                HealthDataType.bleedingDuringPregnancy.toHKSampleType()?.identifier,
                HKCategoryTypeIdentifier.bleedingDuringPregnancy.rawValue
            )
            XCTAssertEqual(
                HealthDataType.bleedingAfterPregnancy.toHKSampleType()?.identifier,
                HKCategoryTypeIdentifier.bleedingAfterPregnancy.rawValue
            )
        }

        #if compiler(>=6.4)
        if #available(iOS 27.0, *) {
            XCTAssertEqual(
                HealthDataType.menopausalState.toHKSampleType()?.identifier,
                HKCategoryTypeIdentifier.menopausalState.rawValue
            )
            XCTAssertEqual(
                HealthDataType.bleedingAfterMenopause.toHKSampleType()?.identifier,
                HKCategoryTypeIdentifier.bleedingAfterMenopause.rawValue
            )
        } else {
            XCTAssertNil(HealthDataType.menopausalState.toHKSampleType())
            XCTAssertNil(HealthDataType.bleedingAfterMenopause.toHKSampleType())
        }
        #else
        XCTAssertNil(HealthDataType.menopausalState.toHKSampleType())
        XCTAssertNil(HealthDataType.bleedingAfterMenopause.toHKSampleType())
        #endif
    }

    func testSymptomTypesMapToHealthKit() {
        let symptoms: [(rawValue: String, identifier: HKCategoryTypeIdentifier)] = [
            ("abdominalCramps", .abdominalCramps),
            ("acne", .acne),
            ("appetiteChanges", .appetiteChanges),
            ("bladderIncontinence", .bladderIncontinence),
            ("bloating", .bloating),
            ("breastPain", .breastPain),
            ("chestTightnessOrPain", .chestTightnessOrPain),
            ("chills", .chills),
            ("constipation", .constipation),
            ("coughing", .coughing),
            ("diarrhea", .diarrhea),
            ("dizziness", .dizziness),
            ("drySkin", .drySkin),
            ("fainting", .fainting),
            ("fatigue", .fatigue),
            ("fever", .fever),
            ("generalizedBodyAche", .generalizedBodyAche),
            ("hairLoss", .hairLoss),
            ("headache", .headache),
            ("heartburn", .heartburn),
            ("hotFlashes", .hotFlashes),
            ("lossOfSmell", .lossOfSmell),
            ("lossOfTaste", .lossOfTaste),
            ("lowerBackPain", .lowerBackPain),
            ("memoryLapse", .memoryLapse),
            ("moodChanges", .moodChanges),
            ("nausea", .nausea),
            ("nightSweats", .nightSweats),
            ("pelvicPain", .pelvicPain),
            ("rapidPoundingOrFlutteringHeartbeat", .rapidPoundingOrFlutteringHeartbeat),
            ("runnyNose", .runnyNose),
            ("shortnessOfBreath", .shortnessOfBreath),
            ("sinusCongestion", .sinusCongestion),
            ("skippedHeartbeat", .skippedHeartbeat),
            ("sleepChanges", .sleepChanges),
            ("soreThroat", .soreThroat),
            ("vaginalDryness", .vaginalDryness),
            ("vomiting", .vomiting),
            ("wheezing", .wheezing),
        ]
        XCTAssertEqual(symptoms.count, 39)

        for symptom in symptoms {
            XCTAssertEqual(
                HealthDataType(rawValue: symptom.rawValue)?.toHKSampleType()?.identifier,
                symptom.identifier.rawValue,
                symptom.rawValue
            )
        }
    }

    func testHealthEventTypesMapToHealthKit() {
        let events: [(rawValue: String, identifier: HKCategoryTypeIdentifier)] = [
            ("appleStandHour", .appleStandHour),
            ("appleWalkingSteadinessEvent", .appleWalkingSteadinessEvent),
            ("environmentalAudioExposureEvent", .environmentalAudioExposureEvent),
            ("headphoneAudioExposureEvent", .headphoneAudioExposureEvent),
            ("highHeartRateEvent", .highHeartRateEvent),
            ("lowHeartRateEvent", .lowHeartRateEvent),
            ("irregularHeartRhythmEvent", .irregularHeartRhythmEvent),
            ("lowCardioFitnessEvent", .lowCardioFitnessEvent),
            ("handwashingEvent", .handwashingEvent),
            ("toothbrushingEvent", .toothbrushingEvent),
        ]
        XCTAssertEqual(events.count, 10)

        for event in events {
            XCTAssertEqual(
                HealthDataType(rawValue: event.rawValue)?.toHKSampleType()?.identifier,
                event.identifier.rawValue,
                event.rawValue
            )
        }

        // Apple renamed the constant in iOS 14 but kept its iOS 13 value, and that value is what is sent.
        XCTAssertEqual(
            HealthDataType.environmentalAudioExposureEvent.toHKSampleType()?.identifier,
            "HKCategoryTypeIdentifierAudioExposureEvent"
        )

        XCTAssertEqual(HealthDataType.sleepApneaEvent.rawValue, "sleepApneaEvent")
        if #available(iOS 18.0, *) {
            XCTAssertEqual(
                HealthDataType.sleepApneaEvent.toHKSampleType()?.identifier,
                HKCategoryTypeIdentifier.sleepApneaEvent.rawValue
            )
        } else {
            XCTAssertNil(HealthDataType.sleepApneaEvent.toHKSampleType())
        }

        XCTAssertEqual(HealthDataType.hypertensionEvent.rawValue, "hypertensionEvent")
        #if compiler(>=6.2.3)
        if #available(iOS 26.2, *) {
            XCTAssertEqual(
                HealthDataType.hypertensionEvent.toHKSampleType()?.identifier,
                HKCategoryTypeIdentifier.hypertensionEvent.rawValue
            )
        } else {
            XCTAssertNil(HealthDataType.hypertensionEvent.toHKSampleType())
        }
        #else
        XCTAssertNil(HealthDataType.hypertensionEvent.toHKSampleType())
        #endif
    }

    func testSymptomSamplesAreSentWithSeverityAndMetadata() {
        let start = Date(timeIntervalSince1970: 1_779_163_200)
        let type = HKCategoryType.categoryType(forIdentifier: .headache)!
        let severe = HKCategorySample(
            type: type,
            value: HKCategoryValueSeverity.severe.rawValue,
            start: start,
            end: start.addingTimeInterval(3_600),
            metadata: ["trigger": "screen time"]
        )
        // Logged by the user as absent, which is data and has to be sent.
        let notPresent = HKCategorySample(
            type: type,
            value: HKCategoryValueSeverity.notPresent.rawValue,
            start: start,
            end: start
        )

        let payload = OpenWearablesHealthSDK.shared.buildCombinedPayload(samples: [severe, notPresent])
        let records = (payload["data"] as? [String: Any])?["records"] as? [[String: Any]] ?? []
        XCTAssertEqual(records.count, 2)

        let severeRow = records.first { $0["id"] as? String == severe.uuid.uuidString }
        XCTAssertEqual(severeRow?["type"] as? String, "HKCategoryTypeIdentifierHeadache")
        XCTAssertEqual(severeRow?["value"] as? Int, 4)
        XCTAssertTrue(severeRow?["unit"] is NSNull)
        XCTAssertEqual(severeRow?["metadata"] as? [String: String], ["trigger": "screen time"])

        let notPresentRow = records.first { $0["id"] as? String == notPresent.uuid.uuidString }
        XCTAssertEqual(notPresentRow?["type"] as? String, "HKCategoryTypeIdentifierHeadache")
        XCTAssertEqual(notPresentRow?["value"] as? Int, 1)
        XCTAssertTrue(notPresentRow?["metadata"] is NSNull)
    }

    func testHealthEventSampleIsSentWithValueAndThreshold() {
        let start = Date(timeIntervalSince1970: 1_779_163_200)
        let vo2Unit = HKUnit.literUnit(with: .milli)
            .unitDivided(by: .gramUnit(with: .kilo))
            .unitDivided(by: .minute())
        let threshold = HKQuantity(unit: vo2Unit, doubleValue: 28)
        let event = HKCategorySample(
            type: HKCategoryType.categoryType(forIdentifier: .lowCardioFitnessEvent)!,
            value: HKCategoryValueLowCardioFitnessEvent.lowFitness.rawValue,
            start: start,
            end: start,
            metadata: [HKMetadataKeyLowCardioFitnessEventThreshold: threshold]
        )

        let payload = OpenWearablesHealthSDK.shared.buildCombinedPayload(samples: [event])
        let records = (payload["data"] as? [String: Any])?["records"] as? [[String: Any]] ?? []

        XCTAssertEqual(records.count, 1)
        XCTAssertEqual(records.first?["type"] as? String, "HKCategoryTypeIdentifierLowCardioFitnessEvent")
        XCTAssertEqual(records.first?["value"] as? Int, 1)
        XCTAssertTrue(records.first?["unit"] is NSNull)
        XCTAssertEqual(
            records.first?["metadata"] as? [String: String],
            [HKMetadataKeyLowCardioFitnessEventThreshold: "\(threshold)"]
        )
    }

    func testDietaryTypesMapToHealthKitQuantityIdentifiers() {
        let dietary = HealthDataType.allCases.filter { $0.rawValue.hasPrefix("dietary") }
        XCTAssertEqual(dietary.count, 39)

        for type in dietary {
            guard let sample = type.toHKSampleType() else {
                XCTFail("\(type.rawValue) did not map to a HealthKit type")
                continue
            }
            XCTAssertEqual(
                sample.identifier,
                "HKQuantityTypeIdentifier" + type.rawValue.prefix(1).uppercased() + type.rawValue.dropFirst()
            )
        }
    }

    func testFoodTypeMapsToHealthKitCorrelation() {
        XCTAssertEqual(HealthDataType.food.rawValue, "food")
        XCTAssertEqual(
            HealthDataType.food.toHKSampleType()?.identifier,
            HKCorrelationTypeIdentifier.food.rawValue
        )
    }

    func testMapTypesAddsFoodWhenDietaryTypesAreRequested() {
        let mapped = OpenWearablesHealthSDK.shared.mapTypes([.dietaryProtein, .steps])
        XCTAssertTrue(mapped.contains { $0.identifier == HKCorrelationTypeIdentifier.food.rawValue })
        XCTAssertTrue(mapped.contains { $0.identifier == HKQuantityTypeIdentifier.dietaryProtein.rawValue })
    }

    func testAuthorizationOmitsFoodCorrelationButSyncStillQueriesIt() {
        let sdk = OpenWearablesHealthSDK.shared
        let previous = sdk.trackedTypes
        defer { sdk.trackedTypes = previous }

        sdk.trackedTypes = sdk.mapTypes([.dietaryEnergyConsumed, .steps, .bloodPressure])
        let authorized = sdk.typesForAuthorization()

        XCTAssertFalse(authorized.contains { $0.identifier == HKCorrelationTypeIdentifier.food.rawValue })
        XCTAssertFalse(authorized.contains { $0.identifier == HKCorrelationTypeIdentifier.bloodPressure.rawValue })
        XCTAssertTrue(authorized.contains { $0.identifier == HKQuantityTypeIdentifier.dietaryEnergyConsumed.rawValue })
        XCTAssertTrue(sdk.getQueryableTypes().contains { $0.identifier == HKCorrelationTypeIdentifier.food.rawValue })
    }

    func testFoodCorrelationEmitsParentAndChildrenInRecords() {
        let start = Date(timeIntervalSince1970: 1_779_163_200) // 2026-05-18-ish just a fixed date
        let energyType = HKQuantityType.quantityType(forIdentifier: .dietaryEnergyConsumed)!
        let proteinType = HKQuantityType.quantityType(forIdentifier: .dietaryProtein)!
        let caffeineType = HKQuantityType.quantityType(forIdentifier: .dietaryCaffeine)!

        let energy = HKQuantitySample(
            type: energyType,
            quantity: HKQuantity(unit: .kilocalorie(), doubleValue: 550),
            start: start,
            end: start
        )
        let protein = HKQuantitySample(
            type: proteinType,
            quantity: HKQuantity(unit: .gram(), doubleValue: 38.2),
            start: start,
            end: start
        )
        let food = HKCorrelation(
            type: HKObjectType.correlationType(forIdentifier: .food)!,
            start: start,
            end: start,
            objects: [energy, protein],
            metadata: [
                HKMetadataKeyFoodType: "Kurczak z ryżem",
                "mealType": "obiad"
            ]
        )
        let caffeine = HKQuantitySample(
            type: caffeineType,
            quantity: HKQuantity(unit: HKUnit.gramUnit(with: .milli), doubleValue: 95),
            start: start.addingTimeInterval(-10_800),
            end: start.addingTimeInterval(-10_800)
        )

        let payload = OpenWearablesHealthSDK.shared.buildCombinedPayload(samples: [food, energy, caffeine])
        let records = payload["data"] as? [String: Any]
        let list = records?["records"] as? [[String: Any]] ?? []

        let foodRow = list.first { $0["type"] as? String == HKCorrelationTypeIdentifier.food.rawValue }
        XCTAssertNotNil(foodRow)
        XCTAssertEqual(foodRow?["id"] as? String, food.uuid.uuidString)
        XCTAssertEqual(foodRow?["value"] as? Int, 1)
        XCTAssertTrue(foodRow?["unit"] is NSNull)
        XCTAssertTrue(foodRow?["parentId"] is NSNull)
        let meta = foodRow?["metadata"] as? [String: Any]
        XCTAssertEqual(meta?["title"] as? String, "Kurczak z ryżem")
        XCTAssertEqual(meta?["mealType"] as? String, "obiad")
        XCTAssertNil(meta?[HKMetadataKeyFoodType])

        let energyRow = list.first { $0["id"] as? String == energy.uuid.uuidString }
        XCTAssertEqual(energyRow?["parentId"] as? String, food.uuid.uuidString)
        XCTAssertEqual(energyRow?["type"] as? String, HKQuantityTypeIdentifier.dietaryEnergyConsumed.rawValue)
        XCTAssertEqual(energyRow?["unit"] as? String, "Cal")

        let proteinRow = list.first { $0["id"] as? String == protein.uuid.uuidString }
        XCTAssertEqual(proteinRow?["parentId"] as? String, food.uuid.uuidString)

        let caffeineRow = list.first { $0["id"] as? String == caffeine.uuid.uuidString }
        XCTAssertTrue(caffeineRow?["parentId"] is NSNull)
        XCTAssertEqual(caffeineRow?["unit"] as? String, "mg")

        // The standalone energy sample is the same UUID as the food child — emit once.
        XCTAssertEqual(list.filter { $0["id"] as? String == energy.uuid.uuidString }.count, 1)
    }

    func testRestoredTypesStillQueryFoodCorrelation() {
        // configure() restores tracked types from the raw values saved by requestAuthorization.
        let restored = OpenWearablesHealthSDK.shared.mapTypesFromStrings(["dietaryProtein", "steps"])
        XCTAssertTrue(restored.contains { $0.identifier == HKCorrelationTypeIdentifier.food.rawValue })
        XCTAssertTrue(restored.contains { $0.identifier == HKQuantityTypeIdentifier.dietaryProtein.rawValue })
    }

    func testDietarySampleOfFoodFromAnotherRoundIsNotSentLoose() {
        let start = Date(timeIntervalSince1970: 1_779_163_200)
        let protein = HKQuantitySample(
            type: HKQuantityType.quantityType(forIdentifier: .dietaryProtein)!,
            quantity: HKQuantity(unit: .gram(), doubleValue: 38.2),
            start: start,
            end: start
        )
        let caffeine = HKQuantitySample(
            type: HKQuantityType.quantityType(forIdentifier: .dietaryCaffeine)!,
            quantity: HKQuantity(unit: HKUnit.gramUnit(with: .milli), doubleValue: 95),
            start: start,
            end: start
        )

        // Protein belongs to a food correlation that the food query sends in another round.
        let payload = OpenWearablesHealthSDK.shared.buildCombinedPayload(
            samples: [protein, caffeine],
            knownFoodChildIds: [protein.uuid]
        )
        let list = (payload["data"] as? [String: Any])?["records"] as? [[String: Any]] ?? []

        XCTAssertFalse(list.contains { $0["id"] as? String == protein.uuid.uuidString })
        let caffeineRow = list.first { $0["id"] as? String == caffeine.uuid.uuidString }
        XCTAssertNotNil(caffeineRow)
        XCTAssertTrue(caffeineRow?["parentId"] is NSNull)
    }

    func testCyclingTypesMapToHealthKit() {
        XCTAssertEqual(HealthDataType.cyclingPower.rawValue, "cyclingPower")
        XCTAssertEqual(HealthDataType.cyclingCadence.rawValue, "cyclingCadence")
        XCTAssertEqual(HealthDataType.cyclingSpeed.rawValue, "cyclingSpeed")
        XCTAssertEqual(HealthDataType.cyclingFunctionalThresholdPower.rawValue, "cyclingFunctionalThresholdPower")

        if #available(iOS 17.0, *) {
            XCTAssertEqual(
                HealthDataType.cyclingPower.toHKSampleType()?.identifier,
                HKQuantityTypeIdentifier.cyclingPower.rawValue
            )
            XCTAssertEqual(
                HealthDataType.cyclingCadence.toHKSampleType()?.identifier,
                HKQuantityTypeIdentifier.cyclingCadence.rawValue
            )
            XCTAssertEqual(
                HealthDataType.cyclingSpeed.toHKSampleType()?.identifier,
                HKQuantityTypeIdentifier.cyclingSpeed.rawValue
            )
            XCTAssertEqual(
                HealthDataType.cyclingFunctionalThresholdPower.toHKSampleType()?.identifier,
                HKQuantityTypeIdentifier.cyclingFunctionalThresholdPower.rawValue
            )
        }
    }

    func testHeartRateVariabilityRMSSDMapsToHealthKit() {
        XCTAssertEqual(HealthDataType.heartRateVariabilityRMSSD.rawValue, "heartRateVariabilityRMSSD")

        #if compiler(>=6.4)
        if #available(iOS 27.0, *) {
            XCTAssertEqual(
                HealthDataType.heartRateVariabilityRMSSD.toHKSampleType()?.identifier,
                HKQuantityTypeIdentifier.heartRateVariabilityRMSSD.rawValue
            )
        } else {
            XCTAssertNil(HealthDataType.heartRateVariabilityRMSSD.toHKSampleType())
        }
        #else
        XCTAssertNil(HealthDataType.heartRateVariabilityRMSSD.toHKSampleType())
        #endif
    }

    func testAppleSleepingWristTemperatureMapsToHealthKit() {
        XCTAssertEqual(
            HealthDataType.appleSleepingWristTemperature.rawValue,
            "appleSleepingWristTemperature"
        )

        if #available(iOS 16.0, *) {
            XCTAssertEqual(
                HealthDataType.appleSleepingWristTemperature.toHKSampleType()?.identifier,
                HKQuantityTypeIdentifier.appleSleepingWristTemperature.rawValue
            )
            // The overnight reading must not collapse into the manual thermometer type.
            XCTAssertNotEqual(
                HealthDataType.appleSleepingWristTemperature.toHKSampleType()?.identifier,
                HKQuantityTypeIdentifier.bodyTemperature.rawValue
            )
        } else {
            XCTAssertNil(HealthDataType.appleSleepingWristTemperature.toHKSampleType())
        }
    }

    func testHeartRateRecoveryMapsToHealthKit() {
        XCTAssertEqual(HealthDataType.heartRateRecoveryOneMinute.rawValue, "heartRateRecoveryOneMinute")

        if #available(iOS 16.0, *) {
            XCTAssertEqual(
                HealthDataType.heartRateRecoveryOneMinute.toHKSampleType()?.identifier,
                HKQuantityTypeIdentifier.heartRateRecoveryOneMinute.rawValue
            )
        }
    }

    func testHeartRateRecoverySampleIsSentInBpm() throws {
        guard #available(iOS 16.0, *) else { throw XCTSkip("heartRateRecoveryOneMinute needs iOS 16") }
        let type = HKQuantityType.quantityType(forIdentifier: .heartRateRecoveryOneMinute)!
        let perMinute = HKUnit.count().unitDivided(by: .minute())
        // HealthKit only accepts count/min for this type, so this is what Apple Watch writes.
        XCTAssertTrue(type.is(compatibleWith: perMinute))
        XCTAssertFalse(type.is(compatibleWith: .count()))

        let start = Date(timeIntervalSince1970: 1_779_163_200)
        let sample = HKQuantitySample(
            type: type,
            quantity: HKQuantity(unit: perMinute, doubleValue: 25),
            start: start,
            end: start
        )

        // Converting this sample to .count() used to throw NSInvalidArgumentException.
        let payload = OpenWearablesHealthSDK.shared.buildCombinedPayload(samples: [sample])
        let records = (payload["data"] as? [String: Any])?["records"] as? [[String: Any]] ?? []

        XCTAssertEqual(records.count, 1)
        XCTAssertEqual(records.first?["type"] as? String, HKQuantityTypeIdentifier.heartRateRecoveryOneMinute.rawValue)
        XCTAssertEqual(records.first?["value"] as? Double, 25)
        XCTAssertEqual(records.first?["unit"] as? String, "bpm")
    }

    func testRunningDynamicsTypesMapToHealthKit() {
        XCTAssertEqual(HealthDataType.runningPower.rawValue, "runningPower")
        XCTAssertEqual(HealthDataType.runningVerticalOscillation.rawValue, "runningVerticalOscillation")
        XCTAssertEqual(HealthDataType.runningGroundContactTime.rawValue, "runningGroundContactTime")

        if #available(iOS 16.0, *) {
            XCTAssertEqual(
                HealthDataType.runningPower.toHKSampleType()?.identifier,
                HKQuantityTypeIdentifier.runningPower.rawValue
            )
            XCTAssertEqual(
                HealthDataType.runningVerticalOscillation.toHKSampleType()?.identifier,
                HKQuantityTypeIdentifier.runningVerticalOscillation.rawValue
            )
            XCTAssertEqual(
                HealthDataType.runningGroundContactTime.toHKSampleType()?.identifier,
                HKQuantityTypeIdentifier.runningGroundContactTime.rawValue
            )
        }
    }

    func testWorkoutLapsIncludeLapSegmentAndMarker() {
        let start = Date(timeIntervalSince1970: 1_700_000_000)
        let lap = HKWorkoutEvent(
            type: .lap,
            dateInterval: DateInterval(start: start, duration: 60),
            metadata: [HKMetadataKeyLapLength: HKQuantity(unit: .meter(), doubleValue: 400)]
        )
        let marker = HKWorkoutEvent(
            type: .marker,
            dateInterval: DateInterval(start: start.addingTimeInterval(60), duration: 0),
            metadata: nil
        )
        let pause = HKWorkoutEvent(
            type: .pause,
            dateInterval: DateInterval(start: start.addingTimeInterval(90), duration: 0),
            metadata: nil
        )
        let workout = HKWorkout(
            activityType: .running,
            start: start,
            end: start.addingTimeInterval(120),
            workoutEvents: [lap, marker, pause],
            totalEnergyBurned: nil,
            totalDistance: nil,
            metadata: nil
        )

        let df = ISO8601DateFormatter()
        let laps = OpenWearablesHealthSDK.shared._buildWorkoutLaps(workout, dateFormatter: df)

        guard let rows = laps as? [[String: Any]] else {
            XCTFail("Expected laps array, got \(laps)")
            return
        }
        XCTAssertEqual(rows.count, 2)
        XCTAssertEqual(rows[0]["type"] as? String, "lap")
        XCTAssertEqual(rows[0]["duration"] as? TimeInterval, 60)
        XCTAssertEqual(rows[0]["distanceM"] as? Double, 400)
        XCTAssertEqual(rows[1]["type"] as? String, "marker")
        XCTAssertEqual(OpenWearablesHealthSDK.shared._workoutEventTypeString(.segment), "segment")
        XCTAssertNil(OpenWearablesHealthSDK.shared._workoutEventTypeString(.pause))
    }

    func testWorkoutWithoutEventsHasNullLaps() {
        let start = Date(timeIntervalSince1970: 1_700_000_000)
        let workout = HKWorkout(
            activityType: .running,
            start: start,
            end: start.addingTimeInterval(60),
            workoutEvents: nil,
            totalEnergyBurned: nil,
            totalDistance: nil,
            metadata: nil
        )
        let laps = OpenWearablesHealthSDK.shared._buildWorkoutLaps(workout, dateFormatter: ISO8601DateFormatter())
        XCTAssertTrue(laps is NSNull)
    }

    func testWorkoutRouteMapsLocationsInTimeOrder() {
        let start = Date(timeIntervalSince1970: 1_700_000_000)
        let second = CLLocation(
            coordinate: CLLocationCoordinate2D(latitude: 52.229701, longitude: 21.012301),
            altitude: 101.7, horizontalAccuracy: 4, verticalAccuracy: -1,
            course: -1, speed: -1, timestamp: start.addingTimeInterval(1)
        )
        let first = CLLocation(
            coordinate: CLLocationCoordinate2D(latitude: 52.229676, longitude: 21.012229),
            altitude: 101.5, horizontalAccuracy: 3.5, verticalAccuracy: 2,
            course: 90, speed: 2.9, timestamp: start
        )
        let invalid = CLLocation(
            coordinate: CLLocationCoordinate2D(latitude: 0, longitude: 0),
            altitude: 0, horizontalAccuracy: -1, verticalAccuracy: -1,
            timestamp: start.addingTimeInterval(2)
        )

        let df = ISO8601DateFormatter()
        let route = OpenWearablesHealthSDK.shared._buildWorkoutRoute([second, invalid, first], dateFormatter: df)

        guard let points = route as? [[String: Any]] else {
            XCTFail("Expected route array, got \(route)")
            return
        }
        XCTAssertEqual(points.count, 2)
        XCTAssertEqual(points[0]["timestamp"] as? String, df.string(from: start))
        XCTAssertEqual(points[0]["latitude"] as? Double, 52.229676)
        XCTAssertEqual(points[0]["longitude"] as? Double, 21.012229)
        XCTAssertEqual(points[0]["altitudeM"] as? Double, 101.5)
        XCTAssertEqual(points[0]["horizontalAccuracyM"] as? Double, 3.5)
        XCTAssertEqual(points[0]["verticalAccuracyM"] as? Double, 2)
        XCTAssertEqual(points[0]["speedMps"] as? Double, 2.9)
        XCTAssertEqual(points[0]["courseDeg"] as? Double, 90)
        // Invalid altitude, speed and course are null rather than CoreLocation's -1.
        XCTAssertTrue(points[1]["altitudeM"] is NSNull)
        XCTAssertTrue(points[1]["verticalAccuracyM"] is NSNull)
        XCTAssertTrue(points[1]["speedMps"] is NSNull)
        XCTAssertTrue(points[1]["courseDeg"] is NSNull)
    }

    func testWorkoutWithoutRouteHasNullRoute() {
        let df = ISO8601DateFormatter()
        XCTAssertTrue(OpenWearablesHealthSDK.shared._buildWorkoutRoute(nil, dateFormatter: df) is NSNull)
        XCTAssertTrue(OpenWearablesHealthSDK.shared._buildWorkoutRoute([], dateFormatter: df) is NSNull)
    }

    func testCombinedPayloadCarriesRouteOfItsWorkout() {
        let start = Date(timeIntervalSince1970: 1_700_000_000)
        let workout = HKWorkout(
            activityType: .running,
            start: start,
            end: start.addingTimeInterval(60),
            workoutEvents: nil,
            totalEnergyBurned: nil,
            totalDistance: nil,
            metadata: nil
        )
        let location = CLLocation(
            coordinate: CLLocationCoordinate2D(latitude: 52.2, longitude: 21.0),
            altitude: 100, horizontalAccuracy: 5, verticalAccuracy: 3, timestamp: start
        )
        let sdk = OpenWearablesHealthSDK.shared

        let withRoute = sdk.buildCombinedPayload(samples: [workout], workoutRoutes: [workout.uuid: [location]])
        let withoutRoute = sdk.buildCombinedPayload(samples: [workout])

        let routed = ((withRoute["data"] as? [String: Any])?["workouts"] as? [[String: Any]])?.first
        let plain = ((withoutRoute["data"] as? [String: Any])?["workouts"] as? [[String: Any]])?.first
        XCTAssertEqual((routed?["route"] as? [[String: Any]])?.count, 1)
        XCTAssertTrue(plain?["route"] is NSNull)
    }

    func testWorkoutsPerRoundAreCappedOnlyWhileRoutesAreTracked() {
        let sdk = OpenWearablesHealthSDK.shared
        let previous = sdk.trackedTypes
        defer { sdk.trackedTypes = previous }
        let workoutType = HKObjectType.workoutType()
        let heartRate = HKObjectType.quantityType(forIdentifier: .heartRate)!
        let cap = OpenWearablesHealthSDK.workoutsPerRoundWithRoutes

        sdk.trackedTypes = sdk.mapTypes([.workout, .workoutRoute, .heartRate])
        XCTAssertEqual(sdk.roundChunkLimit(for: workoutType, perTypeLimit: 666), cap)
        XCTAssertEqual(sdk.roundChunkLimit(for: workoutType, perTypeLimit: 1), 1)
        XCTAssertEqual(sdk.roundChunkLimit(for: heartRate, perTypeLimit: 666), 666)

        sdk.trackedTypes = sdk.mapTypes([.workout, .heartRate])
        XCTAssertEqual(sdk.roundChunkLimit(for: workoutType, perTypeLimit: 666), 666)
    }

    func testWorkoutRouteIsAuthorizedButNotQueriedAsRecords() {
        let sdk = OpenWearablesHealthSDK.shared
        let previous = sdk.trackedTypes
        defer { sdk.trackedTypes = previous }
        let routeIdentifier = HKSeriesType.workoutRoute().identifier

        XCTAssertEqual(HealthDataType.workoutRoute.toHKSampleType()?.identifier, routeIdentifier)

        sdk.trackedTypes = sdk.mapTypes([.workout, .workoutRoute])
        XCTAssertTrue(sdk.typesForAuthorization().contains { $0.identifier == routeIdentifier })
        XCTAssertFalse(sdk.getQueryableTypes().contains { $0.identifier == routeIdentifier })

        sdk.trackedTypes = sdk.mapTypes([.workout])
        XCTAssertFalse(sdk.typesForAuthorization().contains { $0.identifier == routeIdentifier })
    }

    func testInvalidPersistedRefreshURLDoesNotFallBackToSyncHost() {
        let sdk = OpenWearablesHealthSDK.shared
        sdk.configure(host: "https://sync.example.com")
        OpenWearablesHealthSdkKeychain.saveCustomRefreshUrl("not-a-url")
        XCTAssertNil(sdk.tokenRefreshEndpoint)
        sdk.configure(host: "https://sync.example.com")
    }

    /// Simulates a background cold start: persist the host, then drop the
    /// in-memory value the way a fresh process looks before `configure` runs.
    func testApiBaseUrlFallsBackToPersistedHostWithoutConfigure() {
        withIsolatedHostState { sdk in
            OpenWearablesHealthSdkKeychain.saveCustomRefreshUrl(nil)
            OpenWearablesHealthSdkKeychain.saveHost("https://bg-relaunch.example.com/")
            sdk.host = nil

            XCTAssertEqual(sdk.apiBaseUrl, "https://bg-relaunch.example.com/api/v1")
            XCTAssertEqual(
                sdk.tokenRefreshEndpoint?.absoluteString,
                "https://bg-relaunch.example.com/api/v1/token/refresh"
            )
        }
    }

    func testApiBaseUrlPrefersInMemoryHostOverPersisted() {
        withIsolatedHostState { sdk in
            OpenWearablesHealthSdkKeychain.saveCustomRefreshUrl(nil)
            OpenWearablesHealthSdkKeychain.saveHost("https://persisted.example.com")
            sdk.host = "https://in-memory.example.com"

            XCTAssertEqual(sdk.apiBaseUrl, "https://in-memory.example.com/api/v1")
        }
    }

    func testApiBaseUrlNilWhenHostMissingFromMemoryAndPersistence() {
        withIsolatedHostState { sdk in
            OpenWearablesHealthSdkKeychain.saveHost(nil)
            OpenWearablesHealthSdkKeychain.saveCustomRefreshUrl(nil)
            sdk.host = nil

            XCTAssertNil(sdk.apiBaseUrl)
            XCTAssertNil(sdk.tokenRefreshEndpoint)
        }
    }

    func testTokenRefreshUsesPersistedCustomURLWhenHostNotInMemory() {
        withIsolatedHostState { sdk in
            OpenWearablesHealthSdkKeychain.saveHost(nil)
            OpenWearablesHealthSdkKeychain.saveCustomRefreshUrl("https://auth.example.com/v1/refresh")
            sdk.host = nil

            XCTAssertNil(sdk.apiBaseUrl)
            XCTAssertEqual(
                sdk.tokenRefreshEndpoint?.absoluteString,
                "https://auth.example.com/v1/refresh"
            )
        }
    }

    /// The SDK is a singleton, so `init`'s `getHost()` restore cannot be
    /// re-run. These tests clear `host` in memory and rely on the same
    /// persistence fallback `apiBaseUrl` / `tokenRefreshEndpoint` use.
    private func withIsolatedHostState(_ body: (OpenWearablesHealthSDK) -> Void) {
        let sdk = OpenWearablesHealthSDK.shared
        let previousHost = sdk.host
        let previousPersisted = OpenWearablesHealthSdkKeychain.getHost()
        let previousRefresh = OpenWearablesHealthSdkKeychain.getCustomRefreshUrl()
        defer {
            sdk.host = previousHost
            OpenWearablesHealthSdkKeychain.saveHost(previousPersisted)
            OpenWearablesHealthSdkKeychain.saveCustomRefreshUrl(previousRefresh)
        }
        body(sdk)
    }
}
