import CoreLocation
import Foundation
import HealthKit

// MARK: - Public Health Data Type Enum

/// Supported HealthKit data types for authorization and sync.
///
/// Use these values when calling `requestAuthorization(types:completion:)`.
///
/// ```swift
/// sdk.requestAuthorization(types: [.steps, .heartRate, .sleep]) { granted in
///     // ...
/// }
/// ```
public enum HealthDataType: String, CaseIterable, Sendable {
    // Activity & Mobility
    case steps
    case distanceWalkingRunning
    case distanceCycling
    case flightsClimbed
    case walkingSpeed
    case walkingStepLength
    case walkingAsymmetryPercentage
    case walkingDoubleSupportPercentage
    case sixMinuteWalkTestDistance
    case activeEnergy
    case basalEnergy
    
    // Heart & Cardiovascular
    case heartRate
    case restingHeartRate
    case heartRateVariabilitySDNN
    case heartRateVariabilityRMSSD // iOS 27.0+
    case heartRateRecoveryOneMinute
    case vo2Max
    case oxygenSaturation
    case respiratoryRate
    
    // Body Measurements
    case bodyMass
    case height
    case bmi
    case bodyFatPercentage
    case leanBodyMass
    case waistCircumference
    case bodyTemperature
    /// Overnight wrist-temperature samples recorded by Apple Watch (Series 8 and later, iOS 16+).
    /// Distinct from `bodyTemperature`, which carries manual thermometer readings.
    case appleSleepingWristTemperature
    
    // Blood & Metabolic
    case bloodGlucose
    case insulinDelivery
    case bloodPressureSystolic
    case bloodPressureDiastolic
    case bloodPressure
    
    // Sleep & Mindfulness
    case sleep
    case mindfulSession
    
    // Reproductive Health
    case menstrualFlow
    case intermenstrualBleeding
    case infrequentMenstrualCycles
    case irregularMenstrualCycles
    case persistentIntermenstrualBleeding
    case prolongedMenstrualPeriods
    case cervicalMucusQuality
    case ovulationTestResult
    case progesteroneTestResult
    case sexualActivity
    case contraceptive
    case pregnancy
    case pregnancyTestResult
    case lactation
    case bleedingDuringPregnancy // iOS 18.0+
    case bleedingAfterPregnancy // iOS 18.0+
    case menopausalState // iOS 27.0+
    case bleedingAfterMenopause // iOS 27.0+
    case basalBodyTemperature
    
    // Symptoms
    case abdominalCramps
    case acne
    case appetiteChanges
    case bladderIncontinence
    case bloating
    case breastPain
    case chestTightnessOrPain
    case chills
    case constipation
    case coughing
    case diarrhea
    case dizziness
    case drySkin
    case fainting
    case fatigue
    case fever
    case generalizedBodyAche
    case hairLoss
    case headache
    case heartburn
    case hotFlashes
    case lossOfSmell
    case lossOfTaste
    case lowerBackPain
    case memoryLapse
    case moodChanges
    case nausea
    case nightSweats
    case pelvicPain
    case rapidPoundingOrFlutteringHeartbeat
    case runnyNose
    case shortnessOfBreath
    case sinusCongestion
    case skippedHeartbeat
    case sleepChanges
    case soreThroat
    case vaginalDryness
    case vomiting
    case wheezing

    // Health Events
    case appleStandHour
    case appleWalkingSteadinessEvent
    case environmentalAudioExposureEvent
    case headphoneAudioExposureEvent
    case highHeartRateEvent
    case lowHeartRateEvent
    case irregularHeartRhythmEvent
    case lowCardioFitnessEvent
    case handwashingEvent
    case toothbrushingEvent
    case sleepApneaEvent // iOS 18.0+
    case hypertensionEvent // iOS 26.2+

    // Nutrition — HealthKit dietary quantity types (all 39)
    case dietaryEnergyConsumed
    case dietaryCarbohydrates
    case dietaryFiber
    case dietarySugar
    case dietaryProtein
    case dietaryFatTotal
    case dietaryFatSaturated
    case dietaryFatMonounsaturated
    case dietaryFatPolyunsaturated
    case dietaryCholesterol
    case dietarySodium
    case dietaryPotassium
    case dietaryChloride
    case dietaryCaffeine
    case dietaryCalcium
    case dietaryIron
    case dietaryMagnesium
    case dietaryPhosphorus
    case dietaryVitaminA
    case dietaryVitaminB6
    case dietaryVitaminB12
    case dietaryVitaminC
    case dietaryVitaminD
    case dietaryVitaminE
    case dietaryVitaminK
    case dietaryThiamin
    case dietaryRiboflavin
    case dietaryNiacin
    case dietaryFolate
    case dietaryBiotin
    case dietaryPantothenicAcid
    case dietaryZinc
    case dietaryCopper
    case dietaryManganese
    case dietarySelenium
    case dietaryChromium
    case dietaryMolybdenum
    case dietaryIodine
    case dietaryWater
    case food
    
    // Running Dynamics (iOS 16.0+) — sensor-derived, not computable from distance/steps
    case runningPower
    case runningVerticalOscillation
    case runningGroundContactTime

    // Cycling (iOS 17.0+) — Bluetooth power meters and Apple Watch cycling workouts
    case cyclingPower
    case cyclingCadence
    case cyclingSpeed
    case cyclingFunctionalThresholdPower

    // Workout
    case workout
    /// GPS route of each synced workout (`workouts[].route`). Opt-in: only read when
    /// requested, and only together with `.workout`. Not synced as records of its own.
    case workoutRoute

    // Workout Effort (iOS 18.0+ / watchOS 11.0+)
    case workoutEffortScore
    case estimatedWorkoutEffortScore

    // Aliases (alternative names for the same underlying type)
    case restingEnergy
    case bloodOxygen
    
    /// Converts this health data type to the corresponding HealthKit sample type.
    /// Returns `nil` if the type is unavailable on the current OS version.
    public func toHKSampleType() -> HKSampleType? {
        switch self {
        case .steps:
            return HKObjectType.quantityType(forIdentifier: .stepCount)
        case .distanceWalkingRunning:
            return HKObjectType.quantityType(forIdentifier: .distanceWalkingRunning)
        case .distanceCycling:
            return HKObjectType.quantityType(forIdentifier: .distanceCycling)
        case .flightsClimbed:
            return HKObjectType.quantityType(forIdentifier: .flightsClimbed)
        case .walkingSpeed:
            return HKObjectType.quantityType(forIdentifier: .walkingSpeed)
        case .walkingStepLength:
            return HKObjectType.quantityType(forIdentifier: .walkingStepLength)
        case .walkingAsymmetryPercentage:
            return HKObjectType.quantityType(forIdentifier: .walkingAsymmetryPercentage)
        case .walkingDoubleSupportPercentage:
            return HKObjectType.quantityType(forIdentifier: .walkingDoubleSupportPercentage)
        case .sixMinuteWalkTestDistance:
            return HKObjectType.quantityType(forIdentifier: .sixMinuteWalkTestDistance)
        case .activeEnergy:
            return HKObjectType.quantityType(forIdentifier: .activeEnergyBurned)
        case .basalEnergy, .restingEnergy:
            return HKObjectType.quantityType(forIdentifier: .basalEnergyBurned)
        case .heartRate:
            return HKObjectType.quantityType(forIdentifier: .heartRate)
        case .restingHeartRate:
            return HKObjectType.quantityType(forIdentifier: .restingHeartRate)
        case .heartRateVariabilitySDNN:
            return HKObjectType.quantityType(forIdentifier: .heartRateVariabilitySDNN)
        case .heartRateVariabilityRMSSD:
            // The identifier only exists in the iOS 27 SDK, so older Xcode versions
            // compile this type out instead of failing the build.
            #if compiler(>=6.4)
            if #available(iOS 27.0, *) {
                return HKObjectType.quantityType(forIdentifier: .heartRateVariabilityRMSSD)
            }
            #endif
            return nil
        case .heartRateRecoveryOneMinute:
            if #available(iOS 16.0, *) {
                return HKObjectType.quantityType(forIdentifier: .heartRateRecoveryOneMinute)
            }
            return nil
        case .vo2Max:
            return HKObjectType.quantityType(forIdentifier: .vo2Max)
        case .oxygenSaturation, .bloodOxygen:
            return HKObjectType.quantityType(forIdentifier: .oxygenSaturation)
        case .respiratoryRate:
            return HKObjectType.quantityType(forIdentifier: .respiratoryRate)
        case .bodyMass:
            return HKObjectType.quantityType(forIdentifier: .bodyMass)
        case .height:
            return HKObjectType.quantityType(forIdentifier: .height)
        case .bmi:
            return HKObjectType.quantityType(forIdentifier: .bodyMassIndex)
        case .bodyFatPercentage:
            return HKObjectType.quantityType(forIdentifier: .bodyFatPercentage)
        case .leanBodyMass:
            return HKObjectType.quantityType(forIdentifier: .leanBodyMass)
        case .waistCircumference:
            if #available(iOS 16.0, *) {
                return HKObjectType.quantityType(forIdentifier: .waistCircumference)
            }
            return nil
        case .bodyTemperature:
            return HKObjectType.quantityType(forIdentifier: .bodyTemperature)
        case .appleSleepingWristTemperature:
            if #available(iOS 16.0, *) {
                return HKObjectType.quantityType(forIdentifier: .appleSleepingWristTemperature)
            }
            return nil
        case .bloodGlucose:
            return HKObjectType.quantityType(forIdentifier: .bloodGlucose)
        case .insulinDelivery:
            if #available(iOS 16.0, *) {
                return HKObjectType.quantityType(forIdentifier: .insulinDelivery)
            }
            return nil
        case .bloodPressureSystolic:
            return HKObjectType.quantityType(forIdentifier: .bloodPressureSystolic)
        case .bloodPressureDiastolic:
            return HKObjectType.quantityType(forIdentifier: .bloodPressureDiastolic)
        case .bloodPressure:
            return HKObjectType.correlationType(forIdentifier: .bloodPressure)
        case .sleep:
            return HKObjectType.categoryType(forIdentifier: .sleepAnalysis)
        case .mindfulSession:
            return HKObjectType.categoryType(forIdentifier: .mindfulSession)
        case .menstrualFlow:
            return HKObjectType.categoryType(forIdentifier: .menstrualFlow)
        case .intermenstrualBleeding:
            return HKObjectType.categoryType(forIdentifier: .intermenstrualBleeding)
        case .infrequentMenstrualCycles:
            if #available(iOS 16.0, *) {
                return HKObjectType.categoryType(forIdentifier: .infrequentMenstrualCycles)
            }
            return nil
        case .irregularMenstrualCycles:
            if #available(iOS 16.0, *) {
                return HKObjectType.categoryType(forIdentifier: .irregularMenstrualCycles)
            }
            return nil
        case .persistentIntermenstrualBleeding:
            if #available(iOS 16.0, *) {
                return HKObjectType.categoryType(forIdentifier: .persistentIntermenstrualBleeding)
            }
            return nil
        case .prolongedMenstrualPeriods:
            if #available(iOS 16.0, *) {
                return HKObjectType.categoryType(forIdentifier: .prolongedMenstrualPeriods)
            }
            return nil
        case .cervicalMucusQuality:
            return HKObjectType.categoryType(forIdentifier: .cervicalMucusQuality)
        case .ovulationTestResult:
            return HKObjectType.categoryType(forIdentifier: .ovulationTestResult)
        case .progesteroneTestResult:
            return HKObjectType.categoryType(forIdentifier: .progesteroneTestResult)
        case .sexualActivity:
            return HKObjectType.categoryType(forIdentifier: .sexualActivity)
        case .contraceptive:
            return HKObjectType.categoryType(forIdentifier: .contraceptive)
        case .pregnancy:
            return HKObjectType.categoryType(forIdentifier: .pregnancy)
        case .pregnancyTestResult:
            return HKObjectType.categoryType(forIdentifier: .pregnancyTestResult)
        case .lactation:
            return HKObjectType.categoryType(forIdentifier: .lactation)
        case .bleedingDuringPregnancy:
            if #available(iOS 18.0, *) {
                return HKObjectType.categoryType(forIdentifier: .bleedingDuringPregnancy)
            }
            return nil
        case .bleedingAfterPregnancy:
            if #available(iOS 18.0, *) {
                return HKObjectType.categoryType(forIdentifier: .bleedingAfterPregnancy)
            }
            return nil
        case .menopausalState:
            // The identifier only exists in the iOS 27 SDK, so older Xcode versions
            // compile this type out instead of failing the build.
            #if compiler(>=6.4)
            if #available(iOS 27.0, *) {
                return HKObjectType.categoryType(forIdentifier: .menopausalState)
            }
            #endif
            return nil
        case .bleedingAfterMenopause:
            // The identifier only exists in the iOS 27 SDK, so older Xcode versions
            // compile this type out instead of failing the build.
            #if compiler(>=6.4)
            if #available(iOS 27.0, *) {
                return HKObjectType.categoryType(forIdentifier: .bleedingAfterMenopause)
            }
            #endif
            return nil
        case .basalBodyTemperature:
            return HKObjectType.quantityType(forIdentifier: .basalBodyTemperature)
        case .abdominalCramps:
            return HKObjectType.categoryType(forIdentifier: .abdominalCramps)
        case .acne:
            return HKObjectType.categoryType(forIdentifier: .acne)
        case .appetiteChanges:
            return HKObjectType.categoryType(forIdentifier: .appetiteChanges)
        case .bladderIncontinence:
            return HKObjectType.categoryType(forIdentifier: .bladderIncontinence)
        case .bloating:
            return HKObjectType.categoryType(forIdentifier: .bloating)
        case .breastPain:
            return HKObjectType.categoryType(forIdentifier: .breastPain)
        case .chestTightnessOrPain:
            return HKObjectType.categoryType(forIdentifier: .chestTightnessOrPain)
        case .chills:
            return HKObjectType.categoryType(forIdentifier: .chills)
        case .constipation:
            return HKObjectType.categoryType(forIdentifier: .constipation)
        case .coughing:
            return HKObjectType.categoryType(forIdentifier: .coughing)
        case .diarrhea:
            return HKObjectType.categoryType(forIdentifier: .diarrhea)
        case .dizziness:
            return HKObjectType.categoryType(forIdentifier: .dizziness)
        case .drySkin:
            return HKObjectType.categoryType(forIdentifier: .drySkin)
        case .fainting:
            return HKObjectType.categoryType(forIdentifier: .fainting)
        case .fatigue:
            return HKObjectType.categoryType(forIdentifier: .fatigue)
        case .fever:
            return HKObjectType.categoryType(forIdentifier: .fever)
        case .generalizedBodyAche:
            return HKObjectType.categoryType(forIdentifier: .generalizedBodyAche)
        case .hairLoss:
            return HKObjectType.categoryType(forIdentifier: .hairLoss)
        case .headache:
            return HKObjectType.categoryType(forIdentifier: .headache)
        case .heartburn:
            return HKObjectType.categoryType(forIdentifier: .heartburn)
        case .hotFlashes:
            return HKObjectType.categoryType(forIdentifier: .hotFlashes)
        case .lossOfSmell:
            return HKObjectType.categoryType(forIdentifier: .lossOfSmell)
        case .lossOfTaste:
            return HKObjectType.categoryType(forIdentifier: .lossOfTaste)
        case .lowerBackPain:
            return HKObjectType.categoryType(forIdentifier: .lowerBackPain)
        case .memoryLapse:
            return HKObjectType.categoryType(forIdentifier: .memoryLapse)
        case .moodChanges:
            return HKObjectType.categoryType(forIdentifier: .moodChanges)
        case .nausea:
            return HKObjectType.categoryType(forIdentifier: .nausea)
        case .nightSweats:
            return HKObjectType.categoryType(forIdentifier: .nightSweats)
        case .pelvicPain:
            return HKObjectType.categoryType(forIdentifier: .pelvicPain)
        case .rapidPoundingOrFlutteringHeartbeat:
            return HKObjectType.categoryType(forIdentifier: .rapidPoundingOrFlutteringHeartbeat)
        case .runnyNose:
            return HKObjectType.categoryType(forIdentifier: .runnyNose)
        case .shortnessOfBreath:
            return HKObjectType.categoryType(forIdentifier: .shortnessOfBreath)
        case .sinusCongestion:
            return HKObjectType.categoryType(forIdentifier: .sinusCongestion)
        case .skippedHeartbeat:
            return HKObjectType.categoryType(forIdentifier: .skippedHeartbeat)
        case .sleepChanges:
            return HKObjectType.categoryType(forIdentifier: .sleepChanges)
        case .soreThroat:
            return HKObjectType.categoryType(forIdentifier: .soreThroat)
        case .vaginalDryness:
            return HKObjectType.categoryType(forIdentifier: .vaginalDryness)
        case .vomiting:
            return HKObjectType.categoryType(forIdentifier: .vomiting)
        case .wheezing:
            return HKObjectType.categoryType(forIdentifier: .wheezing)
        case .appleStandHour:
            return HKObjectType.categoryType(forIdentifier: .appleStandHour)
        case .appleWalkingSteadinessEvent:
            return HKObjectType.categoryType(forIdentifier: .appleWalkingSteadinessEvent)
        case .environmentalAudioExposureEvent:
            return HKObjectType.categoryType(forIdentifier: .environmentalAudioExposureEvent)
        case .headphoneAudioExposureEvent:
            return HKObjectType.categoryType(forIdentifier: .headphoneAudioExposureEvent)
        case .highHeartRateEvent:
            return HKObjectType.categoryType(forIdentifier: .highHeartRateEvent)
        case .lowHeartRateEvent:
            return HKObjectType.categoryType(forIdentifier: .lowHeartRateEvent)
        case .irregularHeartRhythmEvent:
            return HKObjectType.categoryType(forIdentifier: .irregularHeartRhythmEvent)
        case .lowCardioFitnessEvent:
            return HKObjectType.categoryType(forIdentifier: .lowCardioFitnessEvent)
        case .handwashingEvent:
            return HKObjectType.categoryType(forIdentifier: .handwashingEvent)
        case .toothbrushingEvent:
            return HKObjectType.categoryType(forIdentifier: .toothbrushingEvent)
        case .sleepApneaEvent:
            if #available(iOS 18.0, *) {
                return HKObjectType.categoryType(forIdentifier: .sleepApneaEvent)
            }
            return nil
        case .hypertensionEvent:
            // The identifier only exists in the iOS 26.2 SDK (Xcode 26.2, Swift 6.2.3), so older
            // Xcode versions compile this type out instead of failing the build.
            #if compiler(>=6.2.3)
            if #available(iOS 26.2, *) {
                return HKObjectType.categoryType(forIdentifier: .hypertensionEvent)
            }
            #endif
            return nil
        case .dietaryEnergyConsumed:
            return HKObjectType.quantityType(forIdentifier: .dietaryEnergyConsumed)
        case .dietaryCarbohydrates:
            return HKObjectType.quantityType(forIdentifier: .dietaryCarbohydrates)
        case .dietaryFiber:
            return HKObjectType.quantityType(forIdentifier: .dietaryFiber)
        case .dietarySugar:
            return HKObjectType.quantityType(forIdentifier: .dietarySugar)
        case .dietaryProtein:
            return HKObjectType.quantityType(forIdentifier: .dietaryProtein)
        case .dietaryFatTotal:
            return HKObjectType.quantityType(forIdentifier: .dietaryFatTotal)
        case .dietaryFatSaturated:
            return HKObjectType.quantityType(forIdentifier: .dietaryFatSaturated)
        case .dietaryFatMonounsaturated:
            return HKObjectType.quantityType(forIdentifier: .dietaryFatMonounsaturated)
        case .dietaryFatPolyunsaturated:
            return HKObjectType.quantityType(forIdentifier: .dietaryFatPolyunsaturated)
        case .dietaryCholesterol:
            return HKObjectType.quantityType(forIdentifier: .dietaryCholesterol)
        case .dietarySodium:
            return HKObjectType.quantityType(forIdentifier: .dietarySodium)
        case .dietaryPotassium:
            return HKObjectType.quantityType(forIdentifier: .dietaryPotassium)
        case .dietaryChloride:
            return HKObjectType.quantityType(forIdentifier: .dietaryChloride)
        case .dietaryCaffeine:
            return HKObjectType.quantityType(forIdentifier: .dietaryCaffeine)
        case .dietaryCalcium:
            return HKObjectType.quantityType(forIdentifier: .dietaryCalcium)
        case .dietaryIron:
            return HKObjectType.quantityType(forIdentifier: .dietaryIron)
        case .dietaryMagnesium:
            return HKObjectType.quantityType(forIdentifier: .dietaryMagnesium)
        case .dietaryPhosphorus:
            return HKObjectType.quantityType(forIdentifier: .dietaryPhosphorus)
        case .dietaryVitaminA:
            return HKObjectType.quantityType(forIdentifier: .dietaryVitaminA)
        case .dietaryVitaminB6:
            return HKObjectType.quantityType(forIdentifier: .dietaryVitaminB6)
        case .dietaryVitaminB12:
            return HKObjectType.quantityType(forIdentifier: .dietaryVitaminB12)
        case .dietaryVitaminC:
            return HKObjectType.quantityType(forIdentifier: .dietaryVitaminC)
        case .dietaryVitaminD:
            return HKObjectType.quantityType(forIdentifier: .dietaryVitaminD)
        case .dietaryVitaminE:
            return HKObjectType.quantityType(forIdentifier: .dietaryVitaminE)
        case .dietaryVitaminK:
            return HKObjectType.quantityType(forIdentifier: .dietaryVitaminK)
        case .dietaryThiamin:
            return HKObjectType.quantityType(forIdentifier: .dietaryThiamin)
        case .dietaryRiboflavin:
            return HKObjectType.quantityType(forIdentifier: .dietaryRiboflavin)
        case .dietaryNiacin:
            return HKObjectType.quantityType(forIdentifier: .dietaryNiacin)
        case .dietaryFolate:
            return HKObjectType.quantityType(forIdentifier: .dietaryFolate)
        case .dietaryBiotin:
            return HKObjectType.quantityType(forIdentifier: .dietaryBiotin)
        case .dietaryPantothenicAcid:
            return HKObjectType.quantityType(forIdentifier: .dietaryPantothenicAcid)
        case .dietaryZinc:
            return HKObjectType.quantityType(forIdentifier: .dietaryZinc)
        case .dietaryCopper:
            return HKObjectType.quantityType(forIdentifier: .dietaryCopper)
        case .dietaryManganese:
            return HKObjectType.quantityType(forIdentifier: .dietaryManganese)
        case .dietarySelenium:
            return HKObjectType.quantityType(forIdentifier: .dietarySelenium)
        case .dietaryChromium:
            return HKObjectType.quantityType(forIdentifier: .dietaryChromium)
        case .dietaryMolybdenum:
            return HKObjectType.quantityType(forIdentifier: .dietaryMolybdenum)
        case .dietaryIodine:
            return HKObjectType.quantityType(forIdentifier: .dietaryIodine)
        case .dietaryWater:
            return HKObjectType.quantityType(forIdentifier: .dietaryWater)
        case .food:
            return HKObjectType.correlationType(forIdentifier: .food)
        case .runningPower:
            if #available(iOS 16.0, *) {
                return HKObjectType.quantityType(forIdentifier: .runningPower)
            }
            return nil
        case .runningVerticalOscillation:
            if #available(iOS 16.0, *) {
                return HKObjectType.quantityType(forIdentifier: .runningVerticalOscillation)
            }
            return nil
        case .runningGroundContactTime:
            if #available(iOS 16.0, *) {
                return HKObjectType.quantityType(forIdentifier: .runningGroundContactTime)
            }
            return nil
        case .cyclingPower:
            if #available(iOS 17.0, *) {
                return HKObjectType.quantityType(forIdentifier: .cyclingPower)
            }
            return nil
        case .cyclingCadence:
            if #available(iOS 17.0, *) {
                return HKObjectType.quantityType(forIdentifier: .cyclingCadence)
            }
            return nil
        case .cyclingSpeed:
            if #available(iOS 17.0, *) {
                return HKObjectType.quantityType(forIdentifier: .cyclingSpeed)
            }
            return nil
        case .cyclingFunctionalThresholdPower:
            if #available(iOS 17.0, *) {
                return HKObjectType.quantityType(forIdentifier: .cyclingFunctionalThresholdPower)
            }
            return nil
        case .workout:
            return HKObjectType.workoutType()
        case .workoutRoute:
            return HKSeriesType.workoutRoute()
        case .workoutEffortScore:
            if #available(iOS 18.0, watchOS 11.0, *) {
                return HKObjectType.quantityType(forIdentifier: .workoutEffortScore)
            }
            return nil
        case .estimatedWorkoutEffortScore:
            if #available(iOS 18.0, watchOS 11.0, *) {
                return HKObjectType.quantityType(forIdentifier: .estimatedWorkoutEffortScore)
            }
            return nil
        }
    }
}

extension OpenWearablesHealthSDK {

    // MARK: - Combined payload

    /// Builds one combined sync payload from the samples collected in a round.
    ///
    /// Not a streaming serializer: the payload is accumulated as a dictionary tree and
    /// handed to `JSONSerialization` in one piece, so peak memory scales with the round.
    /// It is bounded by the round size instead - background rounds carry 100 records
    /// (~65 KB), and the 2000-record rounds only run in the foreground.
    ///
    /// `knownFoodChildIds` are dietary samples that belong to a food correlation outside
    /// this round (see `fetchFoodChildIds`). They are skipped here because the food
    /// query sends them with `parentId`, in this round or another one.
    internal func buildCombinedPayload(
        samples: [HKSample],
        knownFoodChildIds: Set<UUID> = [],
        workoutRoutes: [UUID: [CLLocation]] = [:]
    ) -> [String: Any] {
        var workouts: [[String: Any]] = []
        var records: [[String: Any]] = []
        var sleep: [[String: Any]] = []

        let dateFormatter = ISO8601DateFormatter()
        let foodChildIds = _foodChildIds(in: samples).union(knownFoodChildIds)
        
        let batchSize = 100
        for batchStart in stride(from: 0, to: samples.count, by: batchSize) {
            autoreleasepool {
                let batchEnd = min(batchStart + batchSize, samples.count)
                let batch = samples[batchStart..<batchEnd]
                
                for s in batch {
                    if let w = s as? HKWorkout {
                        workouts.append(_mapWorkoutEfficient(w, route: workoutRoutes[w.uuid], dateFormatter: dateFormatter))
                    } else if let q = s as? HKQuantitySample {
                        // Sent as a child of HKCorrelationTypeFood (this round or another).
                        if foodChildIds.contains(q.uuid) { continue }
                        records.append(_mapQuantityEfficient(q, dateFormatter: dateFormatter))
                    } else if let c = s as? HKCategorySample {
                        if c.categoryType.identifier == HKCategoryTypeIdentifier.sleepAnalysis.rawValue {
                            sleep.append(_mapSleepEfficient(c, dateFormatter: dateFormatter))
                        } else {
                            records.append(_mapCategoryEfficient(c, dateFormatter: dateFormatter))
                        }
                    } else if let corr = s as? HKCorrelation {
                        records.append(contentsOf: _mapCorrelationEfficient(corr, dateFormatter: dateFormatter))
                    } else {
                        records.append([
                            "id": s.uuid.uuidString,
                            "type": s.sampleType.identifier,
                            "startDate": dateFormatter.string(from: s.startDate),
                            "endDate": dateFormatter.string(from: s.endDate),
                            "zoneOffset": _zoneOffsetString(metadata: s.metadata, date: s.startDate),
                            "source": _mapSource(s.sourceRevision, device: s.device),
                            "value": NSNull(),
                            "unit": NSNull(),
                            "parentId": NSNull(),
                            "metadata": _metadataDict(s.metadata)
                        ])
                    }
                }
            }
        }
        
        var payload: [String: Any] = [
            "provider": "apple",
            "sdkVersion": OpenWearablesHealthSDK.sdkVersion,
            "syncTimestamp": dateFormatter.string(from: Date()),
            "data": [
                "workouts": workouts,
                "records": records,
                "sleep": sleep
            ]
        ]
        // Backend already reads these (`body.get`); without them the batch is treated as
        // a session-less live upload and cannot be joined to the SyncRun the logs open.
        if let attribution = currentSyncAttribution() {
            payload["syncSessionId"] = attribution.sessionId
            payload["syncType"] = attribution.syncType
        }
        return payload
    }
    
    // MARK: - Type mapping
    
    internal func mapTypes(_ types: [HealthDataType]) -> [HKSampleType] {
        var mapped = types.compactMap { $0.toHKSampleType() }
        // Dietary quantity types can belong to a food correlation. Always read that
        // type as well so the parent record and parentId links can be built.
        if types.contains(where: { $0.rawValue.hasPrefix("dietary") }),
           let food = HKObjectType.correlationType(forIdentifier: .food),
           !mapped.contains(where: { $0.identifier == food.identifier }) {
            mapped.append(food)
        }
        return mapped
    }
    
    /// Legacy mapping from raw strings - used for restoring persisted types from Keychain.
    internal func mapTypesFromStrings(_ names: [String]) -> [HKSampleType] {
        // Go through mapTypes so restored dietary types bring the food correlation back too.
        return mapTypes(names.compactMap { HealthDataType(rawValue: $0) })
    }

    // MARK: - Units / helpers

    /// All temperature identifiers share a unit; `appleSleepingWristTemperature` is iOS 16+, so the
    /// match is by identifier rather than by a `case` in the switches below.
    private func _isTemperatureQuantityType(_ qt: HKQuantityType) -> Bool {
        if qt.identifier == HKQuantityTypeIdentifier.bodyTemperature.rawValue
            || qt.identifier == HKQuantityTypeIdentifier.basalBodyTemperature.rawValue {
            return true
        }
        if #available(iOS 16.0, *) {
            return qt.identifier == HKQuantityTypeIdentifier.appleSleepingWristTemperature.rawValue
        }
        return false
    }

    /// Units HealthKit accepts for dietary quantities, as on a nutrition label.
    /// Energy keeps `Cal` for the type already shipped; the rest are g / mg / mcg / L.
    private func _dietaryUnit(for qt: HKQuantityType) -> (HKUnit, String)? {
        let mg = HKUnit.gramUnit(with: .milli)
        let mcg = HKUnit.gramUnit(with: .micro)
        switch qt {
        case HKObjectType.quantityType(forIdentifier: .dietaryEnergyConsumed):
            return (.kilocalorie(), "Cal")
        case HKObjectType.quantityType(forIdentifier: .dietaryWater):
            return (.liter(), "L")
        case HKObjectType.quantityType(forIdentifier: .dietaryCarbohydrates),
             HKObjectType.quantityType(forIdentifier: .dietaryFiber),
             HKObjectType.quantityType(forIdentifier: .dietarySugar),
             HKObjectType.quantityType(forIdentifier: .dietaryProtein),
             HKObjectType.quantityType(forIdentifier: .dietaryFatTotal),
             HKObjectType.quantityType(forIdentifier: .dietaryFatSaturated),
             HKObjectType.quantityType(forIdentifier: .dietaryFatMonounsaturated),
             HKObjectType.quantityType(forIdentifier: .dietaryFatPolyunsaturated):
            return (.gram(), "g")
        case HKObjectType.quantityType(forIdentifier: .dietaryCholesterol),
             HKObjectType.quantityType(forIdentifier: .dietarySodium),
             HKObjectType.quantityType(forIdentifier: .dietaryPotassium),
             HKObjectType.quantityType(forIdentifier: .dietaryChloride),
             HKObjectType.quantityType(forIdentifier: .dietaryCaffeine),
             HKObjectType.quantityType(forIdentifier: .dietaryCalcium),
             HKObjectType.quantityType(forIdentifier: .dietaryIron),
             HKObjectType.quantityType(forIdentifier: .dietaryMagnesium),
             HKObjectType.quantityType(forIdentifier: .dietaryPhosphorus),
             HKObjectType.quantityType(forIdentifier: .dietaryVitaminB6),
             HKObjectType.quantityType(forIdentifier: .dietaryVitaminC),
             HKObjectType.quantityType(forIdentifier: .dietaryVitaminE),
             HKObjectType.quantityType(forIdentifier: .dietaryThiamin),
             HKObjectType.quantityType(forIdentifier: .dietaryRiboflavin),
             HKObjectType.quantityType(forIdentifier: .dietaryNiacin),
             HKObjectType.quantityType(forIdentifier: .dietaryPantothenicAcid),
             HKObjectType.quantityType(forIdentifier: .dietaryZinc),
             HKObjectType.quantityType(forIdentifier: .dietaryCopper),
             HKObjectType.quantityType(forIdentifier: .dietaryManganese):
            return (mg, "mg")
        case HKObjectType.quantityType(forIdentifier: .dietaryVitaminA),
             HKObjectType.quantityType(forIdentifier: .dietaryVitaminB12),
             HKObjectType.quantityType(forIdentifier: .dietaryVitaminD),
             HKObjectType.quantityType(forIdentifier: .dietaryVitaminK),
             HKObjectType.quantityType(forIdentifier: .dietaryFolate),
             HKObjectType.quantityType(forIdentifier: .dietaryBiotin),
             HKObjectType.quantityType(forIdentifier: .dietarySelenium),
             HKObjectType.quantityType(forIdentifier: .dietaryChromium),
             HKObjectType.quantityType(forIdentifier: .dietaryMolybdenum),
             HKObjectType.quantityType(forIdentifier: .dietaryIodine):
            return (mcg, "mcg")
        default:
            return nil
        }
    }

    private func _getFallbackUnit(for qt: HKQuantityType) -> HKUnit {
        if _isTemperatureQuantityType(qt) {
            return .degreeCelsius()
        }
        switch qt {
        case HKObjectType.quantityType(forIdentifier: .stepCount):
            return .count()
        case HKObjectType.quantityType(forIdentifier: .heartRate),
             HKObjectType.quantityType(forIdentifier: .restingHeartRate):
            return .count().unitDivided(by: .minute())
        case HKObjectType.quantityType(forIdentifier: .distanceWalkingRunning),
             HKObjectType.quantityType(forIdentifier: .distanceCycling):
            return .meter()
        case HKObjectType.quantityType(forIdentifier: .bodyMass),
             HKObjectType.quantityType(forIdentifier: .height):
            return .meter()
        case HKObjectType.quantityType(forIdentifier: .bodyTemperature):
            return .degreeCelsius()
        case HKObjectType.quantityType(forIdentifier: .oxygenSaturation):
            return HKUnit.percent()
        case HKObjectType.quantityType(forIdentifier: .bloodGlucose):
            return HKUnit.gramUnit(with: .milli).unitDivided(by: HKUnit.literUnit(with: .deci))
        case HKObjectType.quantityType(forIdentifier: .bloodPressureSystolic),
             HKObjectType.quantityType(forIdentifier: .bloodPressureDiastolic):
            return HKUnit.millimeterOfMercury()
        default:
            if let unit = _dietaryUnit(for: qt)?.0 {
                return unit
            }
            if #available(iOS 16.0, *) {
                if qt == HKObjectType.quantityType(forIdentifier: .heartRateRecoveryOneMinute) {
                    return .count().unitDivided(by: .minute())
                }
                if qt == HKObjectType.quantityType(forIdentifier: .runningPower) {
                    return .watt()
                }
                if qt == HKObjectType.quantityType(forIdentifier: .runningVerticalOscillation) {
                    return .meterUnit(with: .centi)
                }
                if qt == HKObjectType.quantityType(forIdentifier: .runningGroundContactTime) {
                    return .secondUnit(with: .milli)
                }
            }
            if #available(iOS 17.0, *) {
                if qt == HKObjectType.quantityType(forIdentifier: .cyclingPower)
                    || qt == HKObjectType.quantityType(forIdentifier: .cyclingFunctionalThresholdPower) {
                    return .watt()
                }
                if qt == HKObjectType.quantityType(forIdentifier: .cyclingCadence) {
                    return .count().unitDivided(by: .minute())
                }
                if qt == HKObjectType.quantityType(forIdentifier: .cyclingSpeed) {
                    return .meter().unitDivided(by: .second())
                }
            }
            if #available(iOS 18.0, *) {
                if qt == HKObjectType.quantityType(forIdentifier: .workoutEffortScore)
                    || qt == HKObjectType.quantityType(forIdentifier: .estimatedWorkoutEffortScore) {
                    return .appleEffortScore()
                }
            }
            #if compiler(>=6.4)
            if #available(iOS 27.0, *) {
                if qt == HKObjectType.quantityType(forIdentifier: .heartRateVariabilityRMSSD) {
                    return .secondUnit(with: .milli)
                }
            }
            #endif
            return .count()
        }
    }

    private func _defaultUnit(for qt: HKQuantityType) -> (HKUnit, String) {
        if _isTemperatureQuantityType(qt) {
            return (.degreeCelsius(), "degC")
        }
        switch qt {
        case HKObjectType.quantityType(forIdentifier: .stepCount):
            return (.count(), "count")
        case HKObjectType.quantityType(forIdentifier: .heartRate):
            return (.count().unitDivided(by: .minute()), "bpm")
        case HKObjectType.quantityType(forIdentifier: .restingHeartRate):
            return (.count().unitDivided(by: .minute()), "bpm")
        case HKObjectType.quantityType(forIdentifier: .heartRateVariabilitySDNN):
            return (.secondUnit(with: .milli), "ms")
        case HKObjectType.quantityType(forIdentifier: .basalEnergyBurned),
             HKObjectType.quantityType(forIdentifier: .activeEnergyBurned),
             HKObjectType.quantityType(forIdentifier: .dietaryEnergyConsumed):
            return (.kilocalorie(), "Cal")
        case HKObjectType.quantityType(forIdentifier: .distanceWalkingRunning),
             HKObjectType.quantityType(forIdentifier: .distanceCycling):
            return (.meter(), "m")
        case HKObjectType.quantityType(forIdentifier: .walkingSpeed):
            return (.meter().unitDivided(by: .second()), "m/s")
        case HKObjectType.quantityType(forIdentifier: .walkingStepLength):
            return (.meter(), "m")
        case HKObjectType.quantityType(forIdentifier: .walkingAsymmetryPercentage):
            return (HKUnit.percent(), "%")
        case HKObjectType.quantityType(forIdentifier: .walkingDoubleSupportPercentage):
            return (HKUnit.percent(), "%")
        case HKObjectType.quantityType(forIdentifier: .sixMinuteWalkTestDistance):
            return (.meter(), "m")
        case HKObjectType.quantityType(forIdentifier: .bodyMass):
            return (.gramUnit(with: .kilo), "kg")
        case HKObjectType.quantityType(forIdentifier: .height):
            return (.meter(), "m")
        case HKObjectType.quantityType(forIdentifier: .bodyMassIndex):
            let bmiUnit = HKUnit.gramUnit(with: .kilo).unitDivided(by: HKUnit.meter().unitMultiplied(by: HKUnit.meter()))
            return (bmiUnit, "kg/m²")
        case HKObjectType.quantityType(forIdentifier: .bodyFatPercentage):
            return (HKUnit.percent(), "%")
        case HKObjectType.quantityType(forIdentifier: .leanBodyMass):
            return (.gramUnit(with: .kilo), "kg")
        case HKObjectType.quantityType(forIdentifier: .waistCircumference):
            return (.meter(), "m")
        case HKObjectType.quantityType(forIdentifier: .bodyTemperature):
            return (.degreeCelsius(), "degC")
        case HKObjectType.quantityType(forIdentifier: .oxygenSaturation):
            return (HKUnit.percent(), "%")
        case HKObjectType.quantityType(forIdentifier: .respiratoryRate):
            return (.count().unitDivided(by: .minute()), "breaths/min")
        case HKObjectType.quantityType(forIdentifier: .bloodGlucose):
            let glucoseUnit = HKUnit.gramUnit(with: .milli).unitDivided(by: HKUnit.literUnit(with: .deci))
            return (glucoseUnit, "mg/dL")
        case HKObjectType.quantityType(forIdentifier: .insulinDelivery):
            return (HKUnit.internationalUnit(), "IU")
        case HKObjectType.quantityType(forIdentifier: .bloodPressureSystolic),
             HKObjectType.quantityType(forIdentifier: .bloodPressureDiastolic):
            return (HKUnit.millimeterOfMercury(), "mmHg")
        case HKObjectType.quantityType(forIdentifier: .vo2Max):
            let vo2Unit = HKUnit.literUnit(with: .milli).unitDivided(by: HKUnit.gramUnit(with: .kilo)).unitDivided(by: HKUnit.minute())
            return (vo2Unit, "mL/kg/min")
        case HKObjectType.quantityType(forIdentifier: .flightsClimbed):
            return (.count(), "count")
        default:
            if let dietary = _dietaryUnit(for: qt) {
                return dietary
            }
            if #available(iOS 16.0, *) {
                if qt == HKObjectType.quantityType(forIdentifier: .heartRateRecoveryOneMinute) {
                    // The drop is stored as count/min (Apple's docs say "count", but HealthKit
                    // rejects .count() for this type and converting to it throws). Sent as bpm
                    // like the other heart types (peak HR minus HR at +1 min).
                    return (.count().unitDivided(by: .minute()), "bpm")
                }
                if qt == HKObjectType.quantityType(forIdentifier: .runningPower) {
                    return (.watt(), "W")
                }
                if qt == HKObjectType.quantityType(forIdentifier: .runningVerticalOscillation) {
                    return (.meterUnit(with: .centi), "cm")
                }
                if qt == HKObjectType.quantityType(forIdentifier: .runningGroundContactTime) {
                    return (.secondUnit(with: .milli), "ms")
                }
            }
            if #available(iOS 17.0, *) {
                if qt == HKObjectType.quantityType(forIdentifier: .cyclingPower)
                    || qt == HKObjectType.quantityType(forIdentifier: .cyclingFunctionalThresholdPower) {
                    return (.watt(), "W")
                }
                if qt == HKObjectType.quantityType(forIdentifier: .cyclingCadence) {
                    return (.count().unitDivided(by: .minute()), "count/min")
                }
                if qt == HKObjectType.quantityType(forIdentifier: .cyclingSpeed) {
                    return (.meter().unitDivided(by: .second()), "m/s")
                }
            }
            if #available(iOS 18.0, *) {
                if qt == HKObjectType.quantityType(forIdentifier: .workoutEffortScore)
                    || qt == HKObjectType.quantityType(forIdentifier: .estimatedWorkoutEffortScore) {
                    return (.appleEffortScore(), "appleEffortScore")
                }
            }
            #if compiler(>=6.4)
            if #available(iOS 27.0, *) {
                if qt == HKObjectType.quantityType(forIdentifier: .heartRateVariabilityRMSSD) {
                    return (.secondUnit(with: .milli), "ms")
                }
            }
            #endif
            return (.count(), "count")
        }
    }

    internal func _workoutTypeString(_ t: HKWorkoutActivityType) -> String {
        switch t {
        case .running: return "running"
        case .walking: return "walking"
        case .hiking: return "hiking"
        case .wheelchairRunPace: return "wheelchair_run"
        case .wheelchairWalkPace: return "wheelchair_walk"
        case .cycling: return "cycling"
        case .handCycling: return "hand_cycling"
        case .swimming: return "swimming"
        case .paddleSports: return "paddle_sports"
        case .rowing: return "rowing"
        case .surfingSports: return "surfing"
        case .waterFitness: return "water_fitness"
        case .waterPolo: return "water_polo"
        case .waterSports: return "water_sports"
        case .traditionalStrengthTraining: return "strength_training"
        case .functionalStrengthTraining: return "functional_strength_training"
        case .coreTraining: return "core_training"
        case .crossTraining: return "cross_training"
        case .mixedCardio: return "mixed_cardio"
        case .highIntensityIntervalTraining: return "hiit"
        case .flexibility: return "flexibility"
        case .cooldown: return "cooldown"
        case .elliptical: return "elliptical"
        case .stairClimbing: return "stair_climbing"
        case .stairs: return "stairs"
        case .stepTraining: return "step_training"
        case .fitnessGaming: return "fitness_gaming"
        case .jumpRope: return "jump_rope"
        case .pilates: return "pilates"
        case .preparationAndRecovery: return "preparation_and_recovery"
        case .yoga: return "yoga"
        case .mindAndBody: return "mind_and_body"
        case .barre: return "barre"
        case .taiChi: return "tai_chi"
        case .dance: return "dance"
        case .danceInspiredTraining: return "dance_inspired_training"
        case .socialDance: return "social_dance"
        case .cardioDance: return "cardio_dance"
        case .tennis: return "tennis"
        case .tableTennis: return "table_tennis"
        case .badminton: return "badminton"
        case .squash: return "squash"
        case .racquetball: return "racquetball"
        case .pickleball: return "pickleball"
        case .soccer: return "soccer"
        case .basketball: return "basketball"
        case .baseball: return "baseball"
        case .softball: return "softball"
        case .americanFootball: return "american_football"
        case .australianFootball: return "australian_football"
        case .rugby: return "rugby"
        case .hockey: return "hockey"
        case .lacrosse: return "lacrosse"
        case .volleyball: return "volleyball"
        case .handball: return "handball"
        case .cricket: return "cricket"
        case .discSports: return "disc_sports"
        case .boxing: return "boxing"
        case .kickboxing: return "kickboxing"
        case .martialArts: return "martial_arts"
        case .wrestling: return "wrestling"
        case .fencing: return "fencing"
        case .snowSports: return "snow_sports"
        case .crossCountrySkiing: return "cross_country_skiing"
        case .downhillSkiing: return "downhill_skiing"
        case .snowboarding: return "snowboarding"
        case .skatingSports: return "skating"
        case .curling: return "curling"
        case .golf: return "golf"
        case .archery: return "archery"
        case .fishing: return "fishing"
        case .hunting: return "hunting"
        case .climbing: return "climbing"
        case .equestrianSports: return "equestrian"
        case .play: return "play"
        case .trackAndField: return "track_and_field"
        case .bowling: return "bowling"
        case .gymnastics: return "gymnastics"
        case .mixedMetabolicCardioTraining: return "mixed_metabolic_cardio_training"
        case .sailing: return "sailing"
        case .swimBikeRun: return "swim_bike_run"
        case .transition: return "transition"
        case .underwaterDiving: return "underwater_diving"
        case .other: return "other"
        @unknown default: return "other"
        }
    }

    
    // MARK: - Memory-efficient mappers
    
    private func _foodChildIds(in samples: [HKSample]) -> Set<UUID> {
        var ids = Set<UUID>()
        for sample in samples {
            guard let corr = sample as? HKCorrelation,
                  corr.correlationType.identifier == HKCorrelationTypeIdentifier.food.rawValue else {
                continue
            }
            for object in corr.objects {
                ids.insert(object.uuid)
            }
        }
        return ids
    }

    private func _mapQuantityEfficient(
        _ q: HKQuantitySample,
        dateFormatter: ISO8601DateFormatter,
        parentId: Any = NSNull()
    ) -> [String: Any] {
        let (unit, unitOut) = _defaultUnit(for: q.quantityType)
        
        var value: Double
        let finalUnit: String
        
        if q.quantity.is(compatibleWith: unit) {
            value = q.quantity.doubleValue(for: unit)
            finalUnit = unitOut
        } else {
            let fallbackUnit = _getFallbackUnit(for: q.quantityType)
            value = q.quantity.doubleValue(for: fallbackUnit)
            finalUnit = fallbackUnit.unitString
        }

        // HKUnit.percent() is a 0-1 fraction; "%" is sent on a 0-100 scale.
        if finalUnit == "%" {
            value *= 100
        }

        return [
            "id": q.uuid.uuidString,
            "type": q.quantityType.identifier,
            "startDate": dateFormatter.string(from: q.startDate),
            "endDate": dateFormatter.string(from: q.endDate),
            "zoneOffset": _zoneOffsetString(metadata: q.metadata, date: q.startDate),
            "source": _mapSource(q.sourceRevision, device: q.device),
            "value": value,
            "unit": finalUnit,
            "parentId": parentId,
            "metadata": _metadataDict(q.metadata)
        ]
    }

    private func _mapCategoryEfficient(_ c: HKCategorySample, dateFormatter: ISO8601DateFormatter) -> [String: Any] {
        return [
            "id": c.uuid.uuidString,
            "type": c.categoryType.identifier,
            "startDate": dateFormatter.string(from: c.startDate),
            "endDate": dateFormatter.string(from: c.endDate),
            "zoneOffset": _zoneOffsetString(metadata: c.metadata, date: c.startDate),
            "source": _mapSource(c.sourceRevision, device: c.device),
            "value": c.value,
            "unit": NSNull(),
            "parentId": NSNull(),
            "metadata": _metadataDict(c.metadata)
        ]
    }

    private func _mapSleepEfficient(_ c: HKCategorySample, dateFormatter: ISO8601DateFormatter) -> [String: Any] {
        return [
            "id": c.uuid.uuidString,
            "parentId": NSNull(),
            "stage": _sleepStageString(c.value),
            "startDate": dateFormatter.string(from: c.startDate),
            "endDate": dateFormatter.string(from: c.endDate),
            "zoneOffset": _zoneOffsetString(metadata: c.metadata, date: c.startDate),
            "source": _mapSource(c.sourceRevision, device: c.device),
            "values": NSNull(),
            "metadata": NSNull()
        ]
    }

    private func _mapCorrelationEfficient(_ corr: HKCorrelation, dateFormatter: ISO8601DateFormatter) -> [[String: Any]] {
        if corr.correlationType.identifier == HKCorrelationTypeIdentifier.food.rawValue {
            return _mapFoodCorrelation(corr, dateFormatter: dateFormatter)
        }

        var records: [[String: Any]] = []
        let source = _mapSource(corr.sourceRevision, device: corr.device)

        for sample in corr.objects {
            if let q = sample as? HKQuantitySample {
                let (unit, unitOut) = _defaultUnit(for: q.quantityType)
                let value = q.quantity.doubleValue(for: unit)
                records.append([
                    "id": q.uuid.uuidString,
                    "type": q.quantityType.identifier,
                    "startDate": dateFormatter.string(from: q.startDate),
                    "endDate": dateFormatter.string(from: q.endDate),
                    "zoneOffset": _zoneOffsetString(metadata: q.metadata, fallback: corr.metadata, date: q.startDate),
                    "source": source,
                    "value": value,
                    "unit": unitOut,
                    "parentId": NSNull(),
                    "metadata": _metadataDict(q.metadata)
                ])
            }
        }
        return records
    }

    /// Food stays in `records[]`: one parent row for the correlation, then each
    /// dietary child with `parentId` = the food UUID. Title / meal type stay in
    /// metadata — HealthKit does not guarantee them.
    private func _mapFoodCorrelation(_ corr: HKCorrelation, dateFormatter: ISO8601DateFormatter) -> [[String: Any]] {
        var records: [[String: Any]] = [[
            "id": corr.uuid.uuidString,
            "type": corr.correlationType.identifier,
            "startDate": dateFormatter.string(from: corr.startDate),
            "endDate": dateFormatter.string(from: corr.endDate),
            "zoneOffset": _zoneOffsetString(metadata: corr.metadata, date: corr.startDate),
            "source": _mapSource(corr.sourceRevision, device: corr.device),
            "value": 1,
            "unit": NSNull(),
            "parentId": NSNull(),
            "metadata": _foodMetadataDict(corr.metadata)
        ]]

        for sample in corr.objects {
            if let q = sample as? HKQuantitySample {
                records.append(_mapQuantityEfficient(q, dateFormatter: dateFormatter, parentId: corr.uuid.uuidString))
            }
        }
        return records
    }

    private func _mapWorkoutEfficient(
        _ w: HKWorkout, route: [CLLocation]?, dateFormatter: ISO8601DateFormatter
    ) -> [String: Any] {
        let stats = _buildWorkoutStats(w)

        return [
            "id": w.uuid.uuidString,
            "parentId": NSNull(),
            "type": _workoutTypeString(w.workoutActivityType),
            "startDate": dateFormatter.string(from: w.startDate),
            "endDate": dateFormatter.string(from: w.endDate),
            "zoneOffset": _zoneOffsetString(metadata: w.metadata, date: w.startDate),
            "source": _mapSource(w.sourceRevision, device: w.device),
            "title": NSNull(),
            "notes": NSNull(),
            "values": stats,
            "segments": NSNull(),
            "laps": _buildWorkoutLaps(w, dateFormatter: dateFormatter),
            "route": _buildWorkoutRoute(route, dateFormatter: dateFormatter),
            "samples": NSNull(),
            "metadata": NSNull()
        ]
    }

    // MARK: - Workout route

    /// Maps the `CLLocation`s of a workout's `HKWorkoutRoute` into the payload `route` array.
    /// Locations with a negative horizontal accuracy carry no valid coordinates and are
    /// dropped; altitude, speed and course are null when CoreLocation marks them invalid.
    /// Returns `NSNull()` when there is no route (or route reading is not enabled).
    internal func _buildWorkoutRoute(_ locations: [CLLocation]?, dateFormatter: ISO8601DateFormatter) -> Any {
        guard let locations = locations else { return NSNull() }
        let points: [[String: Any]] = locations
            .filter { $0.horizontalAccuracy >= 0 }
            .sorted { $0.timestamp < $1.timestamp }
            .map { loc in
                let hasAltitude = loc.verticalAccuracy >= 0
                return [
                    "timestamp": dateFormatter.string(from: loc.timestamp),
                    "latitude": loc.coordinate.latitude,
                    "longitude": loc.coordinate.longitude,
                    "altitudeM": hasAltitude ? loc.altitude : NSNull(),
                    "horizontalAccuracyM": loc.horizontalAccuracy,
                    "verticalAccuracyM": hasAltitude ? loc.verticalAccuracy : NSNull(),
                    "speedMps": loc.speed >= 0 ? loc.speed : NSNull(),
                    "courseDeg": loc.course >= 0 ? loc.course : NSNull()
                ]
            }
        return points.isEmpty ? NSNull() : points
    }
    
    // MARK: - Workout laps / events

    /// Maps HealthKit workout events (lap / segment / marker) into the payload `laps` array.
    /// Returns `NSNull()` when the workout has none of those events.
    internal func _buildWorkoutLaps(_ w: HKWorkout, dateFormatter: ISO8601DateFormatter) -> Any {
        let events = w.workoutEvents ?? []
        let laps: [[String: Any]] = events.compactMap { ev in
            guard let type = _workoutEventTypeString(ev.type) else { return nil }
            var lap: [String: Any] = [
                "type": type,
                "startDate": dateFormatter.string(from: ev.dateInterval.start),
                "endDate": dateFormatter.string(from: ev.dateInterval.end),
                "duration": ev.dateInterval.duration,
                "metadata": _metadataDict(ev.metadata)
            ]
            if let length = ev.metadata?[HKMetadataKeyLapLength] as? HKQuantity {
                lap["distanceM"] = length.doubleValue(for: .meter())
            }
            return lap
        }
        return laps.isEmpty ? NSNull() : laps
    }

    internal func _workoutEventTypeString(_ type: HKWorkoutEventType) -> String? {
        switch type {
        case .lap: return "lap"
        case .segment: return "segment"
        case .marker: return "marker"
        default: return nil
        }
    }

    // MARK: - Workout stats builder (shared between mappers)
    
    private func _buildWorkoutStats(_ w: HKWorkout) -> [[String: Any]] {
        var stats: [[String: Any]] = []
        
        stats.append([
            "type": "duration",
            "value": w.duration,
            "unit": "s"
        ])
        
        if #available(iOS 16.0, *) {
            if let energyType = HKQuantityType.quantityType(forIdentifier: .activeEnergyBurned),
               let energyStats = w.statistics(for: energyType),
               let sum = energyStats.sumQuantity() {
                stats.append(["type": "activeEnergyBurned", "value": sum.doubleValue(for: .kilocalorie()), "unit": "kcal"])
            }
            if let basalType = HKQuantityType.quantityType(forIdentifier: .basalEnergyBurned),
               let basalStats = w.statistics(for: basalType),
               let sum = basalStats.sumQuantity() {
                stats.append(["type": "basalEnergyBurned", "value": sum.doubleValue(for: .kilocalorie()), "unit": "kcal"])
            }
            let distanceTypes: [HKQuantityTypeIdentifier] = [.distanceWalkingRunning, .distanceCycling, .distanceSwimming, .distanceDownhillSnowSports]
            for distanceTypeId in distanceTypes {
                if let distType = HKQuantityType.quantityType(forIdentifier: distanceTypeId),
                   let distStats = w.statistics(for: distType),
                   let sum = distStats.sumQuantity() {
                    stats.append(["type": "distance", "value": sum.doubleValue(for: .meter()), "unit": "m"])
                    break
                }
            }
            if let stepType = HKQuantityType.quantityType(forIdentifier: .stepCount),
               let stepStats = w.statistics(for: stepType),
               let sum = stepStats.sumQuantity() {
                stats.append(["type": "stepCount", "value": sum.doubleValue(for: .count()), "unit": "count"])
            }
            if let strokeType = HKQuantityType.quantityType(forIdentifier: .swimmingStrokeCount),
               let strokeStats = w.statistics(for: strokeType),
               let sum = strokeStats.sumQuantity() {
                stats.append(["type": "swimmingStrokeCount", "value": sum.doubleValue(for: .count()), "unit": "count"])
            }
            if let hrType = HKQuantityType.quantityType(forIdentifier: .heartRate),
               let hrStats = w.statistics(for: hrType) {
                let bpmUnit = HKUnit.count().unitDivided(by: .minute())
                if let min = hrStats.minimumQuantity() { stats.append(["type": "minHeartRate", "value": min.doubleValue(for: bpmUnit), "unit": "bpm"]) }
                if let avg = hrStats.averageQuantity() { stats.append(["type": "averageHeartRate", "value": avg.doubleValue(for: bpmUnit), "unit": "bpm"]) }
                if let max = hrStats.maximumQuantity() { stats.append(["type": "maxHeartRate", "value": max.doubleValue(for: bpmUnit), "unit": "bpm"]) }
            }
            if let powerType = HKQuantityType.quantityType(forIdentifier: .runningPower),
               let powerStats = w.statistics(for: powerType),
               let avg = powerStats.averageQuantity() {
                stats.append(["type": "averageRunningPower", "value": avg.doubleValue(for: .watt()), "unit": "W"])
            }
            if let speedType = HKQuantityType.quantityType(forIdentifier: .runningSpeed),
               let speedStats = w.statistics(for: speedType),
               let avg = speedStats.averageQuantity() {
                stats.append(["type": "averageRunningSpeed", "value": avg.doubleValue(for: HKUnit.meter().unitDivided(by: .second())), "unit": "m/s"])
            }
            if let strideType = HKQuantityType.quantityType(forIdentifier: .runningStrideLength),
               let strideStats = w.statistics(for: strideType),
               let avg = strideStats.averageQuantity() {
                stats.append(["type": "averageRunningStrideLength", "value": avg.doubleValue(for: .meter()), "unit": "m"])
            }
            if let oscType = HKQuantityType.quantityType(forIdentifier: .runningVerticalOscillation),
               let oscStats = w.statistics(for: oscType),
               let avg = oscStats.averageQuantity() {
                stats.append(["type": "averageVerticalOscillation", "value": avg.doubleValue(for: .meterUnit(with: .centi)), "unit": "cm"])
            }
            if let gctType = HKQuantityType.quantityType(forIdentifier: .runningGroundContactTime),
               let gctStats = w.statistics(for: gctType),
               let avg = gctStats.averageQuantity() {
                stats.append(["type": "averageGroundContactTime", "value": avg.doubleValue(for: .secondUnit(with: .milli)), "unit": "ms"])
            }
            if #available(iOS 17.0, *) {
                if let powerType = HKQuantityType.quantityType(forIdentifier: .cyclingPower),
                   let powerStats = w.statistics(for: powerType),
                   let avg = powerStats.averageQuantity() {
                    stats.append(["type": "averageCyclingPower", "value": avg.doubleValue(for: .watt()), "unit": "W"])
                }
                if let cadenceType = HKQuantityType.quantityType(forIdentifier: .cyclingCadence),
                   let cadenceStats = w.statistics(for: cadenceType),
                   let avg = cadenceStats.averageQuantity() {
                    stats.append(["type": "averageCyclingCadence", "value": avg.doubleValue(for: .count().unitDivided(by: .minute())), "unit": "count/min"])
                }
                if let speedType = HKQuantityType.quantityType(forIdentifier: .cyclingSpeed),
                   let speedStats = w.statistics(for: speedType),
                   let avg = speedStats.averageQuantity() {
                    stats.append(["type": "averageCyclingSpeed", "value": avg.doubleValue(for: HKUnit.meter().unitDivided(by: .second())), "unit": "m/s"])
                }
            }
        } else {
            if let energy = w.totalEnergyBurned {
                stats.append(["type": "activeEnergyBurned", "value": energy.doubleValue(for: .kilocalorie()), "unit": "kcal"])
            }
            if let dist = w.totalDistance {
                stats.append(["type": "distance", "value": dist.doubleValue(for: .meter()), "unit": "m"])
            }
        }
        
        // Metadata-based statistics
        if let elevationAscended = w.metadata?[HKMetadataKeyElevationAscended] as? HKQuantity { stats.append(["type": "elevationAscended", "value": elevationAscended.doubleValue(for: .meter()), "unit": "m"]) }
        if let elevationDescended = w.metadata?[HKMetadataKeyElevationDescended] as? HKQuantity { stats.append(["type": "elevationDescended", "value": elevationDescended.doubleValue(for: .meter()), "unit": "m"]) }
        if let avgSpeed = w.metadata?[HKMetadataKeyAverageSpeed] as? HKQuantity { stats.append(["type": "averageSpeed", "value": avgSpeed.doubleValue(for: HKUnit.meter().unitDivided(by: .second())), "unit": "m/s"]) }
        if let maxSpeed = w.metadata?[HKMetadataKeyMaximumSpeed] as? HKQuantity { stats.append(["type": "maxSpeed", "value": maxSpeed.doubleValue(for: HKUnit.meter().unitDivided(by: .second())), "unit": "m/s"]) }
        if let avgMETs = w.metadata?[HKMetadataKeyAverageMETs] as? HKQuantity { stats.append(["type": "averageMETs", "value": avgMETs.doubleValue(for: HKUnit.kilocalorie().unitDivided(by: HKUnit.gramUnit(with: .kilo).unitMultiplied(by: .hour()))), "unit": "kcal/kg/hr"]) }
        if let lapLength = w.metadata?[HKMetadataKeyLapLength] as? HKQuantity { stats.append(["type": "lapLength", "value": lapLength.doubleValue(for: .meter()), "unit": "m"]) }
        if let swimmingLocationType = w.metadata?[HKMetadataKeySwimmingLocationType] as? NSNumber { stats.append(["type": "swimmingLocationType", "value": swimmingLocationType.intValue, "unit": "enum"]) }
        if let indoorWorkout = w.metadata?[HKMetadataKeyIndoorWorkout] as? Bool { stats.append(["type": "indoorWorkout", "value": indoorWorkout ? 1 : 0, "unit": "bool"]) }
        if let weatherTemp = w.metadata?[HKMetadataKeyWeatherTemperature] as? HKQuantity { stats.append(["type": "weatherTemperature", "value": weatherTemp.doubleValue(for: .degreeCelsius()), "unit": "degC"]) }
        if let weatherHumidity = w.metadata?[HKMetadataKeyWeatherHumidity] as? HKQuantity { stats.append(["type": "weatherHumidity", "value": weatherHumidity.doubleValue(for: .percent()) * 100, "unit": "%"]) }
        
        return stats
    }
    
    // MARK: - Source mapper (unified format)
    
    // Bundle id prefix of samples written by Apple's own devices (iPhone, Apple Watch)
    private static let appleOwnSourcePrefix = "com.apple.health."

    private func _mapSource(_ sourceRevision: HKSourceRevision, device: HKDevice?) -> [String: Any] {
        // productType is the hardware the writer app ran on. It names the producing device only for
        // Apple's own sources; for a third-party writer (e.g. Oura) it is the relaying iPhone, so the
        // model comes from the HKDevice the writer attached, if any.
        let isAppleOwn = sourceRevision.source.bundleIdentifier.hasPrefix(Self.appleOwnSourcePrefix)
        let productType = isAppleOwn ? sourceRevision.productType : nil
        let deviceModel = isAppleOwn ? productType : device?.model
        var result: [String: Any] = [
            "appId": sourceRevision.source.bundleIdentifier,
            "name": sourceRevision.source.name,
            "deviceId": NSNull(),
            "deviceName": (device?.name) as Any? ?? NSNull(),
            "deviceManufacturer": (device?.manufacturer) as Any? ?? NSNull(),
            "deviceModel": deviceModel as Any? ?? NSNull(),
            "deviceType": _inferDeviceType(productType: productType, device: device),
            "recordingMethod": NSNull()
        ]

        if let hw = device?.hardwareVersion { result["deviceHardwareVersion"] = hw }
        if let sw = device?.softwareVersion { result["deviceSoftwareVersion"] = sw }

        let osVersion = sourceRevision.operatingSystemVersion
        result["operatingSystemVersion"] = [
            "majorVersion": osVersion.majorVersion,
            "minorVersion": osVersion.minorVersion,
            "patchVersion": osVersion.patchVersion
        ]

        return result
    }
    
    private func _inferDeviceType(productType: String?, device: HKDevice?) -> Any {
        if let pt = productType?.lowercased() {
            if pt.contains("watch") { return "watch" }
            if pt.contains("iphone") { return "phone" }
            if pt.contains("ipad") { return "phone" }
        }
        if let name = device?.name?.lowercased() {
            if name.contains("watch") { return "watch" }
            if name.contains("iphone") { return "phone" }
        }
        return NSNull()
    }
    
    // MARK: - Metadata (unified: dict or null)
    
    private func _metadataDict(_ meta: [String: Any]?) -> Any {
        guard let meta = meta, !meta.isEmpty else { return NSNull() }
        var result: [String: Any] = [:]
        for (k, v) in meta {
            result[k] = "\(v)"
        }
        return result
    }

    /// Food metadata uses stable payload keys: `title` (from `HKFoodType`) and `mealType`.
    /// Neither is guaranteed by HealthKit — omit the key when the source left it out.
    private func _foodMetadataDict(_ meta: [String: Any]?) -> Any {
        guard var result = _metadataDict(meta) as? [String: Any] else { return NSNull() }
        if result["title"] == nil, let foodType = result[HKMetadataKeyFoodType] {
            result["title"] = foodType
        }
        result.removeValue(forKey: HKMetadataKeyFoodType)
        return result.isEmpty ? NSNull() : result
    }
    
    // MARK: - Zone Offset
    
    private func _zoneOffsetString(metadata: [String: Any]?, fallback: [String: Any]? = nil, date: Date) -> Any {
        if let tzName = metadata?[HKMetadataKeyTimeZone] as? String,
           let tz = TimeZone(identifier: tzName) {
            return _formatZoneOffset(tz.secondsFromGMT(for: date))
        }
        if let tzName = fallback?[HKMetadataKeyTimeZone] as? String,
           let tz = TimeZone(identifier: tzName) {
            return _formatZoneOffset(tz.secondsFromGMT(for: date))
        }
        return NSNull()
    }
    
    private func _formatZoneOffset(_ totalSeconds: Int) -> String {
        let sign = totalSeconds >= 0 ? "+" : "-"
        let abs = Swift.abs(totalSeconds)
        return String(format: "%@%02d:%02d", sign, abs / 3600, (abs % 3600) / 60)
    }
    
    // MARK: - Sleep stage mapping
    
    private func _sleepStageString(_ value: Int) -> String {
        switch value {
        case 0: return "in_bed"
        case 1: return "sleeping"
        case 2: return "awake"
        case 3: return "light"
        case 4: return "deep"
        case 5: return "rem"
        default: return "unknown"
        }
    }
}

// MARK: - Sync Attribution

/// What started a sync run. Sent with every upload as `X-Open-Wearables-Sync-Trigger`,
/// so server logs can tell HealthKit wake-ups from BGTasks and app launches.
internal enum SyncTrigger: String {
    /// `startBackgroundSync()` - first export or the incremental sync right after it.
    case start
    /// Interrupted sync resumed when a saved session is restored on launch.
    case restore
    /// `resumeSync()` called by the app.
    case resume
    /// Full export started by `resetAnchors()`.
    case reset
    /// HealthKit background delivery woke the app.
    case healthKitObserver = "healthkit_observer"
    case appRefresh = "bg_app_refresh"
    case processing = "bg_processing"
    /// Interrupted sync resumed when the app returned to the foreground.
    case foreground
    /// Deferred sync resumed after the device was unlocked.
    case unlock
    /// Sync resumed after the network came back.
    case network
}

/// Sync attribution sent as headers on an upload. Captured when the batch is built,
/// so a 401 retry reports the same state as the original attempt.
internal struct SyncRequestContext {
    let inBackground: Bool
    let trigger: SyncTrigger

    var appState: String { inBackground ? "background" : "foreground" }
}
