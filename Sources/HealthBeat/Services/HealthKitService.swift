import CryptoKit
import CoreLocation
import Foundation
import HealthKit

final class HealthKitService {

    static let shared = HealthKitService()
    let store = HKHealthStore()

    private init() {}

    // MARK: - Availability

    var isAvailable: Bool { HKHealthStore.isHealthDataAvailable() }

    // MARK: - Authorization

    func requestAllPermissions() async throws {
        guard isAvailable else { throw HKError(.errorHealthDataUnavailable) }
        let readTypes = HealthDataTypes.allReadTypes
        try await store.requestAuthorization(toShare: [], read: readTypes)
        await requestVisionPrescriptionAuthorization()
        if #available(iOS 26, *) {
            await requestMedicationAuthorization()
        }
    }

    func authorizationStatus(for type: HKObjectType) -> HKAuthorizationStatus {
        store.authorizationStatus(for: type)
    }

    /// Request authorization for a specific subset of read types.
    func requestPermissions(for types: Set<HKObjectType>) async throws {
        guard isAvailable else { throw HKError(.errorHealthDataUnavailable) }
        try await store.requestAuthorization(toShare: [], read: types)
    }

    /// Check authorization status for all requested types.
    /// Returns two arrays: "processed" types and "not yet requested" types.
    ///
    /// HealthKit's `authorizationStatus(for:)` only tracks *write* authorization.
    /// Since this app requests read-only access (`toShare: []`), the statuses mean:
    ///   - `.notDetermined`   → HealthKit dialog has never been shown for this type (needs requesting)
    ///   - `.sharingDenied`   → dialog was shown and user went through it; read grant/deny is hidden by iOS
    ///   - `.sharingAuthorized` → write was also granted (not expected here)
    ///
    /// After the user approves the HealthKit dialog, all read-only types transition
    /// from `.notDetermined` to `.sharingDenied`. Treating `.sharingDenied` as "denied"
    /// is therefore incorrect — it just means the dialog was already shown.
    ///
    /// "denied" here means `.notDetermined` (never shown the dialog), which is the
    /// only case where calling `requestAuthorization` will actually surface the iOS prompt.
    func checkAllPermissionStatuses() -> (granted: [HKObjectType], denied: [HKObjectType]) {
        let allTypes = HealthDataTypes.allReadTypes
        var granted: [HKObjectType] = []
        var denied: [HKObjectType] = []
        for type in allTypes {
            let status = store.authorizationStatus(for: type)
            if status == .notDetermined {
                denied.append(type)
            } else {
                granted.append(type)
            }
        }
        return (granted, denied)
    }

    // MARK: - Quantity Samples

    func fetchQuantitySamples(
        typeID: HKQuantityTypeIdentifier,
        unit: HKUnit,
        from startDate: Date? = nil,
        limit: Int = HKObjectQueryNoLimit,
        ascending: Bool = true
    ) async throws -> [HKQuantitySample] {
        guard let type = HKObjectType.quantityType(forIdentifier: typeID) else { return [] }

        let predicate: NSPredicate?
        if let start = startDate {
            predicate = HKQuery.predicateForSamples(withStart: start, end: nil)
        } else {
            predicate = nil
        }

        let sortDesc = NSSortDescriptor(
            key: HKSampleSortIdentifierStartDate,
            ascending: ascending
        )

        return try await withCheckedThrowingContinuation { continuation in
            let query = HKSampleQuery(
                sampleType: type,
                predicate: predicate,
                limit: limit,
                sortDescriptors: [sortDesc]
            ) { _, samples, error in
                if let error = error {
                    continuation.resume(throwing: error)
                } else {
                    continuation.resume(returning: (samples as? [HKQuantitySample]) ?? [])
                }
            }
            store.execute(query)
        }
    }

    // MARK: - Category Samples

    func fetchCategorySamples(
        typeID: HKCategoryTypeIdentifier,
        from startDate: Date? = nil,
        limit: Int = HKObjectQueryNoLimit,
        ascending: Bool = true
    ) async throws -> [HKCategorySample] {
        guard let type = HKObjectType.categoryType(forIdentifier: typeID) else { return [] }

        let predicate: NSPredicate?
        if let start = startDate {
            predicate = HKQuery.predicateForSamples(withStart: start, end: nil)
        } else {
            predicate = nil
        }

        let sortDesc = NSSortDescriptor(key: HKSampleSortIdentifierStartDate, ascending: ascending)

        return try await withCheckedThrowingContinuation { continuation in
            let query = HKSampleQuery(
                sampleType: type,
                predicate: predicate,
                limit: limit,
                sortDescriptors: [sortDesc]
            ) { _, samples, error in
                if let error = error {
                    continuation.resume(throwing: error)
                } else {
                    continuation.resume(returning: (samples as? [HKCategorySample]) ?? [])
                }
            }
            store.execute(query)
        }
    }

    // MARK: - Workouts

    func fetchWorkouts(from startDate: Date? = nil, limit: Int = HKObjectQueryNoLimit) async throws -> [HKWorkout] {
        let predicate: NSPredicate?
        if let start = startDate {
            predicate = HKQuery.predicateForSamples(withStart: start, end: nil)
        } else {
            predicate = nil
        }

        let sortDesc = NSSortDescriptor(key: HKSampleSortIdentifierStartDate, ascending: true)

        return try await withCheckedThrowingContinuation { continuation in
            let query = HKSampleQuery(
                sampleType: .workoutType(),
                predicate: predicate,
                limit: limit,
                sortDescriptors: [sortDesc]
            ) { _, samples, error in
                if let error = error {
                    continuation.resume(throwing: error)
                } else {
                    continuation.resume(returning: (samples as? [HKWorkout]) ?? [])
                }
            }
            store.execute(query)
        }
    }

    // MARK: - Blood Pressure (Correlation)

    func fetchBloodPressure(from startDate: Date? = nil, until endDate: Date? = nil) async throws -> [HKCorrelation] {
        guard let type = HKObjectType.correlationType(forIdentifier: .bloodPressure) else { return [] }

        let predicate: NSPredicate?
        if startDate != nil || endDate != nil {
            predicate = HKQuery.predicateForSamples(withStart: startDate, end: endDate, options: .strictStartDate)
        } else {
            predicate = nil
        }

        return try await withCheckedThrowingContinuation { continuation in
            let query = HKCorrelationQuery(
                type: type,
                predicate: predicate,
                samplePredicates: nil
            ) { _, correlations, error in
                if let error = error {
                    continuation.resume(throwing: error)
                } else {
                    continuation.resume(returning: correlations ?? [])
                }
            }
            store.execute(query)
        }
    }

    /// One blood-pressure reading, whichever way its source stored it in HealthKit.
    struct BloodPressureReading {
        /// The correlation's UUID, or — for a standalone pair — the systolic sample's UUID.
        let uuid: UUID
        let systolic: Double    // mmHg
        let diastolic: Double   // mmHg
        let startDate: Date
        let sourceName: String
        let deviceName: String?
        /// Set only for a reading built from standalone samples: the UUIDs it was paired from.
        let pairedFrom: (systolic: UUID, diastolic: UUID)?
    }

    /// Every blood-pressure reading whose start lies in [startDate, endDate]: the
    /// `bloodPressure` correlations, plus systolic/diastolic samples a source saved
    /// WITHOUT a correlation (some cuffless wearables do), paired by source + start +
    /// end. Correlation members are excluded from the standalone set so a reading is
    /// never counted twice. `unpaired` counts standalone samples with no partner.
    func fetchBloodPressureReadings(
        from startDate: Date? = nil, until endDate: Date? = nil
    ) async throws -> (readings: [BloodPressureReading], unpaired: Int) {
        let systolicType = HKQuantityType(.bloodPressureSystolic)
        let diastolicType = HKQuantityType(.bloodPressureDiastolic)
        let mmHg = HKUnit.millimeterOfMercury()

        var readings: [BloodPressureReading] = []
        for corr in try await fetchBloodPressure(from: startDate, until: endDate) {
            guard
                let sys = (corr.objects(for: systolicType) as? Set<HKQuantitySample>)?.first,
                let dia = (corr.objects(for: diastolicType) as? Set<HKQuantitySample>)?.first
            else { continue }
            readings.append(BloodPressureReading(
                uuid: corr.uuid,
                systolic: sys.quantity.doubleValue(for: mmHg),
                diastolic: dia.quantity.doubleValue(for: mmHg),
                startDate: corr.startDate,
                sourceName: corr.sourceRevision.source.name,
                deviceName: corr.device?.name,
                pairedFrom: nil
            ))
        }

        // Members of correlations in a day-widened window, so a member whose own start
        // differs slightly from its correlation's is still recognised as one.
        let dayPad: TimeInterval = 86_400
        var memberUUIDs = Set<UUID>()
        for corr in try await fetchBloodPressure(
            from: startDate?.addingTimeInterval(-dayPad), until: endDate?.addingTimeInterval(dayPad)
        ) {
            for obj in corr.objects { memberUUIDs.insert(obj.uuid) }
        }

        func standalone(_ id: HKQuantityTypeIdentifier) async throws -> [String: [HKQuantitySample]] {
            var groups: [String: [HKQuantitySample]] = [:]
            try await streamQuantitySamples(typeID: id, from: startDate, until: endDate) { batch in
                for s in batch where !memberUUIDs.contains(s.uuid) {
                    let key = "\(s.sourceBundleID)|\(s.startDate.timeIntervalSince1970)|\(s.endDate.timeIntervalSince1970)"
                    groups[key, default: []].append(s)
                }
            }
            return groups
        }
        let sysGroups = try await standalone(.bloodPressureSystolic)
        let diaGroups = try await standalone(.bloodPressureDiastolic)

        var unpaired = 0
        for key in Set(sysGroups.keys).union(diaGroups.keys) {
            // Deterministic order so a re-run pairs the same samples (stable row UUIDs).
            let sys = (sysGroups[key] ?? []).sorted { $0.uuid.uuidString < $1.uuid.uuidString }
            let dia = (diaGroups[key] ?? []).sorted { $0.uuid.uuidString < $1.uuid.uuidString }
            let n = min(sys.count, dia.count)
            unpaired += (sys.count - n) + (dia.count - n)
            for i in 0..<n {
                readings.append(BloodPressureReading(
                    uuid: sys[i].uuid,
                    systolic: sys[i].quantity.doubleValue(for: mmHg),
                    diastolic: dia[i].quantity.doubleValue(for: mmHg),
                    startDate: sys[i].startDate,
                    sourceName: sys[i].sourceDisplayName,
                    deviceName: sys[i].deviceName,
                    pairedFrom: (sys[i].uuid, dia[i].uuid)
                ))
            }
        }
        return (readings, unpaired)
    }

    // MARK: - ECG

    func fetchECG(from startDate: Date? = nil, until endDate: Date? = nil) async throws -> [HKElectrocardiogram] {
        let predicate: NSPredicate?
        if startDate != nil || endDate != nil {
            predicate = HKQuery.predicateForSamples(withStart: startDate, end: endDate, options: .strictStartDate)
        } else {
            predicate = nil
        }

        let sortDesc = NSSortDescriptor(key: HKSampleSortIdentifierStartDate, ascending: true)

        return try await withCheckedThrowingContinuation { continuation in
            let query = HKSampleQuery(
                sampleType: HKObjectType.electrocardiogramType(),
                predicate: predicate,
                limit: HKObjectQueryNoLimit,
                sortDescriptors: [sortDesc]
            ) { _, samples, error in
                if let error = error {
                    continuation.resume(throwing: error)
                } else {
                    continuation.resume(returning: (samples as? [HKElectrocardiogram]) ?? [])
                }
            }
            store.execute(query)
        }
    }

    func fetchECGVoltageMeasurements(for ecg: HKElectrocardiogram) async throws -> [HKElectrocardiogram.VoltageMeasurement] {
        try await withCheckedThrowingContinuation { continuation in
            var measurements: [HKElectrocardiogram.VoltageMeasurement] = []
            let lock = NSLock()
            var resumed = false

            // 30-second safety timeout
            DispatchQueue.global().asyncAfter(deadline: .now() + 30) {
                lock.lock()
                defer { lock.unlock() }
                guard !resumed else { return }
                resumed = true
                continuation.resume(returning: [])
            }

            let query = HKElectrocardiogramQuery(ecg) { _, result in
                switch result {
                case .measurement(let m):
                    lock.lock()
                    measurements.append(m)
                    lock.unlock()
                case .done:
                    lock.lock()
                    defer { lock.unlock() }
                    guard !resumed else { return }
                    resumed = true
                    continuation.resume(returning: measurements)
                case .error(let err):
                    lock.lock()
                    defer { lock.unlock() }
                    guard !resumed else { return }
                    resumed = true
                    continuation.resume(throwing: err)
                @unknown default:
                    lock.lock()
                    defer { lock.unlock() }
                    guard !resumed else { return }
                    resumed = true
                    continuation.resume(returning: measurements)
                }
            }
            store.execute(query)
        }
    }

    // MARK: - Audiogram

    func fetchAudiograms(from startDate: Date? = nil, until endDate: Date? = nil) async throws -> [HKAudiogramSample] {
        let predicate: NSPredicate?
        if startDate != nil || endDate != nil {
            predicate = HKQuery.predicateForSamples(withStart: startDate, end: endDate, options: .strictStartDate)
        } else {
            predicate = nil
        }

        let sortDesc = NSSortDescriptor(key: HKSampleSortIdentifierStartDate, ascending: true)

        return try await withCheckedThrowingContinuation { continuation in
            let query = HKSampleQuery(
                sampleType: HKObjectType.audiogramSampleType(),
                predicate: predicate,
                limit: HKObjectQueryNoLimit,
                sortDescriptors: [sortDesc]
            ) { _, samples, error in
                if let error = error {
                    continuation.resume(throwing: error)
                } else {
                    continuation.resume(returning: (samples as? [HKAudiogramSample]) ?? [])
                }
            }
            store.execute(query)
        }
    }

    // MARK: - Activity Summaries

    func fetchActivitySummaries(from startDate: Date? = nil, until endDate: Date? = nil) async throws -> [HKActivitySummary] {
        let calendar = Calendar.current
        let predicate: NSPredicate?
        if let start = startDate {
            var startComponents = calendar.dateComponents([.era, .year, .month, .day], from: start)
            startComponents.calendar = calendar
            var endComponents = calendar.dateComponents([.era, .year, .month, .day], from: endDate ?? Date())
            endComponents.calendar = calendar
            predicate = HKQuery.predicate(forActivitySummariesBetweenStart: startComponents, end: endComponents)
        } else {
            predicate = nil
        }
        return try await withCheckedThrowingContinuation { continuation in
            let query = HKActivitySummaryQuery(predicate: predicate) { _, summaries, error in
                if let error = error {
                    continuation.resume(throwing: error)
                } else {
                    continuation.resume(returning: summaries ?? [])
                }
            }
            store.execute(query)
        }
    }

    // MARK: - Workout Routes

    func fetchWorkoutRoutes(for workout: HKWorkout) async throws -> [HKWorkoutRoute] {
        let predicate = HKQuery.predicateForObjects(from: workout)
        return try await withCheckedThrowingContinuation { continuation in
            let query = HKSampleQuery(
                sampleType: HKSeriesType.workoutRoute(),
                predicate: predicate,
                limit: HKObjectQueryNoLimit,
                sortDescriptors: nil
            ) { _, samples, error in
                if let error = error {
                    continuation.resume(throwing: error)
                } else {
                    continuation.resume(returning: (samples as? [HKWorkoutRoute]) ?? [])
                }
            }
            store.execute(query)
        }
    }

    func fetchRouteLocations(for route: HKWorkoutRoute) async throws -> [CLLocation] {
        try await withCheckedThrowingContinuation { continuation in
            var locations: [CLLocation] = []
            let lock = NSLock()
            var resumed = false

            // 30-second safety timeout — some routes never call done:true
            DispatchQueue.global().asyncAfter(deadline: .now() + 30) {
                lock.lock()
                defer { lock.unlock() }
                guard !resumed else { return }
                resumed = true
                continuation.resume(returning: [])
            }

            let query = HKWorkoutRouteQuery(route: route) { _, newLocations, done, error in
                if let error = error {
                    lock.lock()
                    defer { lock.unlock() }
                    guard !resumed else { return }
                    resumed = true
                    continuation.resume(throwing: error)
                    return
                }
                if let locs = newLocations {
                    lock.lock()
                    locations.append(contentsOf: locs)
                    lock.unlock()
                }
                if done {
                    lock.lock()
                    defer { lock.unlock() }
                    guard !resumed else { return }
                    resumed = true
                    continuation.resume(returning: locations)
                }
            }
            store.execute(query)
        }
    }

    // MARK: - Medications (iOS 26+)

    func requestVisionPrescriptionAuthorization() async {
        try? await store.requestPerObjectReadAuthorization(
            for: HKObjectType.visionPrescriptionType(),
            predicate: nil
        )
    }

    @available(iOS 26, *)
    func requestMedicationAuthorization() async {
        try? await store.requestPerObjectReadAuthorization(
            for: HKObjectType.userAnnotatedMedicationType(),
            predicate: nil
        )
    }

    @available(iOS 26, *)
    func fetchUserAnnotatedMedications() async throws -> [HKUserAnnotatedMedication] {
        let descriptor = HKUserAnnotatedMedicationQueryDescriptor()
        return try await descriptor.result(for: store)
    }

    @available(iOS 26, *)
    func fetchMedicationDoseEvents(
        from startDate: Date? = nil,
        until endDate: Date? = nil,
        additionalPredicate: NSPredicate? = nil
    ) async throws -> [HKMedicationDoseEvent] {
        let doseType = HKObjectType.medicationDoseEventType()
        let datePredicate: NSPredicate? = (startDate != nil || endDate != nil)
            ? HKQuery.predicateForSamples(withStart: startDate, end: endDate, options: .strictStartDate)
            : nil
        let predicate: NSPredicate?
        switch (datePredicate, additionalPredicate) {
        case (let d?, let a?): predicate = NSCompoundPredicate(andPredicateWithSubpredicates: [d, a])
        case (let d?, nil):    predicate = d
        case (nil, let a?):    predicate = a
        case (nil, nil):       predicate = nil
        }
        let sortDesc = NSSortDescriptor(key: HKSampleSortIdentifierStartDate, ascending: true)

        return try await withCheckedThrowingContinuation { continuation in
            let query = HKSampleQuery(
                sampleType: doseType,
                predicate: predicate,
                limit: HKObjectQueryNoLimit,
                sortDescriptors: [sortDesc]
            ) { _, samples, error in
                if let error = error {
                    continuation.resume(throwing: error)
                } else {
                    continuation.resume(returning: (samples as? [HKMedicationDoseEvent]) ?? [])
                }
            }
            store.execute(query)
        }
    }

    @available(iOS 26, *)
    func countMedicationDoseEvents() async -> Int {
        let doseType = HKObjectType.medicationDoseEventType()
        return await withCheckedContinuation { continuation in
            let query = HKSampleQuery(
                sampleType: doseType,
                predicate: nil,
                limit: HKObjectQueryNoLimit,
                sortDescriptors: nil
            ) { _, samples, _ in
                continuation.resume(returning: samples?.count ?? 0)
            }
            store.execute(query)
        }
    }

    // MARK: - Vision Prescriptions (iOS 16+)

    func fetchVisionPrescriptions(from startDate: Date? = nil, until endDate: Date? = nil) async throws -> [HKVisionPrescription] {
        let type = HKObjectType.visionPrescriptionType()
        let predicate: NSPredicate? = (startDate != nil || endDate != nil)
            ? HKQuery.predicateForSamples(withStart: startDate, end: endDate, options: .strictStartDate)
            : nil
        let sortDesc = NSSortDescriptor(key: HKSampleSortIdentifierStartDate, ascending: true)

        return try await withCheckedThrowingContinuation { continuation in
            let query = HKSampleQuery(
                sampleType: type,
                predicate: predicate,
                limit: HKObjectQueryNoLimit,
                sortDescriptors: [sortDesc]
            ) { _, samples, error in
                if let error = error {
                    continuation.resume(throwing: error)
                } else {
                    continuation.resume(returning: (samples as? [HKVisionPrescription]) ?? [])
                }
            }
            store.execute(query)
        }
    }

    // MARK: - State of Mind (iOS 18+)

    @available(iOS 18, *)
    func fetchStateOfMind(from startDate: Date? = nil, until endDate: Date? = nil) async throws -> [HKStateOfMind] {
        let type = HKObjectType.stateOfMindType()
        let predicate: NSPredicate? = (startDate != nil || endDate != nil)
            ? HKQuery.predicateForSamples(withStart: startDate, end: endDate, options: .strictStartDate)
            : nil
        let sortDesc = NSSortDescriptor(key: HKSampleSortIdentifierStartDate, ascending: true)

        return try await withCheckedThrowingContinuation { continuation in
            let query = HKSampleQuery(
                sampleType: type,
                predicate: predicate,
                limit: HKObjectQueryNoLimit,
                sortDescriptors: [sortDesc]
            ) { _, samples, error in
                if let error = error {
                    continuation.resume(throwing: error)
                } else {
                    continuation.resume(returning: (samples as? [HKStateOfMind]) ?? [])
                }
            }
            store.execute(query)
        }
    }

    // MARK: - Count queries (sync validation)

    func countSamples(type: HKSampleType) async -> Int {
        await withCheckedContinuation { continuation in
            let query = HKSampleQuery(
                sampleType: type, predicate: nil,
                limit: HKObjectQueryNoLimit, sortDescriptors: nil
            ) { _, samples, _ in
                continuation.resume(returning: samples?.count ?? 0)
            }
            store.execute(query)
        }
    }

    func countActivitySummaries() async -> Int {
        await withCheckedContinuation { continuation in
            let query = HKActivitySummaryQuery(predicate: nil) { _, summaries, _ in
                continuation.resume(returning: summaries?.count ?? 0)
            }
            store.execute(query)
        }
    }

    func latestSampleDate(for sampleType: HKSampleType) async -> Date? {
        await withCheckedContinuation { continuation in
            let sortDesc = NSSortDescriptor(key: HKSampleSortIdentifierStartDate, ascending: false)
            let query = HKSampleQuery(
                sampleType: sampleType,
                predicate: nil,
                limit: 1,
                sortDescriptors: [sortDesc]
            ) { _, samples, _ in
                continuation.resume(returning: samples?.first?.startDate)
            }
            store.execute(query)
        }
    }

    // MARK: - Streaming queries (memory-efficient paged reads)
    //
    // Uses HKSampleQuery with offset-based pagination for full syncs to guarantee
    // ALL historical data is returned. HKAnchoredObjectQuery can skip records for
    // certain data types (e.g. AppleSleepingWristTemperature) when there is no
    // prior anchor, because it was designed for change-tracking, not bulk export.

    private func pagedBatch<T: HKSample>(
        type: HKSampleType,
        predicate: NSPredicate?,
        limit: Int,
        offset: Int
    ) async throws -> [T] {
        try await withCheckedThrowingContinuation { cont in
            // HKSampleQuery does not support offset directly, so we use
            // limit + sort + date-based cursor. For simplicity and reliability,
            // fetch in pages using limit with ascending sort.
            let sortDesc = NSSortDescriptor(key: HKSampleSortIdentifierStartDate, ascending: true)
            let query = HKSampleQuery(
                sampleType: type,
                predicate: predicate,
                limit: limit,
                sortDescriptors: [sortDesc]
            ) { _, samples, error in
                if let error = error {
                    cont.resume(throwing: error)
                } else {
                    cont.resume(returning: (samples as? [T]) ?? [])
                }
            }
            store.execute(query)
        }
    }

    func streamQuantitySamples(
        typeID: HKQuantityTypeIdentifier,
        from startDate: Date?,
        until endDate: Date? = nil,
        batchSize: Int = 5_000,
        handler: ([HKQuantitySample]) async throws -> Void
    ) async throws {
        guard let type = HKObjectType.quantityType(forIdentifier: typeID) else { return }

        // Use cursor-based pagination: fetch a batch, then use the last sample's
        // start date as the lower bound for the next query. This guarantees we get
        // ALL historical data, unlike HKAnchoredObjectQuery.
        var cursorDate = startDate
        while true {
            let predicate: NSPredicate?
            if let start = cursorDate, let end = endDate {
                predicate = HKQuery.predicateForSamples(withStart: start, end: end, options: .strictStartDate)
            } else if let start = cursorDate {
                predicate = HKQuery.predicateForSamples(withStart: start, end: nil, options: .strictStartDate)
            } else if let end = endDate {
                predicate = HKQuery.predicateForSamples(withStart: .distantPast, end: end, options: .strictStartDate)
            } else {
                predicate = nil
            }
            let sortDesc = NSSortDescriptor(key: HKSampleSortIdentifierStartDate, ascending: true)

            let samples: [HKQuantitySample] = try await withCheckedThrowingContinuation { cont in
                let query = HKSampleQuery(
                    sampleType: type,
                    predicate: predicate,
                    limit: batchSize,
                    sortDescriptors: [sortDesc]
                ) { _, results, error in
                    if let error = error {
                        cont.resume(throwing: error)
                    } else {
                        cont.resume(returning: (results as? [HKQuantitySample]) ?? [])
                    }
                }
                store.execute(query)
            }

            guard !samples.isEmpty else { break }
            try await handler(samples)

            if samples.count < batchSize { break }

            // Advance cursor past the last sample to avoid infinite loops.
            // Add a tiny epsilon to avoid re-fetching the same sample.
            if let lastDate = samples.last?.startDate {
                cursorDate = lastDate.addingTimeInterval(0.001)
            } else {
                break
            }
        }
    }

    func streamCategorySamples(
        typeID: HKCategoryTypeIdentifier,
        from startDate: Date?,
        until endDate: Date? = nil,
        batchSize: Int = 5_000,
        handler: ([HKCategorySample]) async throws -> Void
    ) async throws {
        guard let type = HKObjectType.categoryType(forIdentifier: typeID) else { return }

        var cursorDate = startDate
        while true {
            let predicate: NSPredicate?
            if let start = cursorDate, let end = endDate {
                predicate = HKQuery.predicateForSamples(withStart: start, end: end, options: .strictStartDate)
            } else if let start = cursorDate {
                predicate = HKQuery.predicateForSamples(withStart: start, end: nil, options: .strictStartDate)
            } else if let end = endDate {
                predicate = HKQuery.predicateForSamples(withStart: .distantPast, end: end, options: .strictStartDate)
            } else {
                predicate = nil
            }
            let sortDesc = NSSortDescriptor(key: HKSampleSortIdentifierStartDate, ascending: true)

            let samples: [HKCategorySample] = try await withCheckedThrowingContinuation { cont in
                let query = HKSampleQuery(
                    sampleType: type,
                    predicate: predicate,
                    limit: batchSize,
                    sortDescriptors: [sortDesc]
                ) { _, results, error in
                    if let error = error {
                        cont.resume(throwing: error)
                    } else {
                        cont.resume(returning: (results as? [HKCategorySample]) ?? [])
                    }
                }
                store.execute(query)
            }

            guard !samples.isEmpty else { break }
            try await handler(samples)

            if samples.count < batchSize { break }

            if let lastDate = samples.last?.startDate {
                cursorDate = lastDate.addingTimeInterval(0.001)
            } else {
                break
            }
        }
    }

    func streamWorkouts(
        from startDate: Date?,
        until endDate: Date? = nil,
        batchSize: Int = 1_000,
        handler: ([HKWorkout]) async throws -> Void
    ) async throws {
        var cursorDate = startDate
        while true {
            let predicate: NSPredicate?
            if let start = cursorDate, let end = endDate {
                predicate = HKQuery.predicateForSamples(withStart: start, end: end, options: .strictStartDate)
            } else if let start = cursorDate {
                predicate = HKQuery.predicateForSamples(withStart: start, end: nil, options: .strictStartDate)
            } else if let end = endDate {
                predicate = HKQuery.predicateForSamples(withStart: .distantPast, end: end, options: .strictStartDate)
            } else {
                predicate = nil
            }
            let sortDesc = NSSortDescriptor(key: HKSampleSortIdentifierStartDate, ascending: true)

            let samples: [HKWorkout] = try await withCheckedThrowingContinuation { cont in
                let query = HKSampleQuery(
                    sampleType: .workoutType(),
                    predicate: predicate,
                    limit: batchSize,
                    sortDescriptors: [sortDesc]
                ) { _, results, error in
                    if let error = error {
                        cont.resume(throwing: error)
                    } else {
                        cont.resume(returning: (results as? [HKWorkout]) ?? [])
                    }
                }
                store.execute(query)
            }

            guard !samples.isEmpty else { break }
            try await handler(samples)

            if samples.count < batchSize { break }

            if let lastDate = samples.last?.startDate {
                cursorDate = lastDate.addingTimeInterval(0.001)
            } else {
                break
            }
        }
    }

    // MARK: - Observer Queries

    func enableBackgroundDelivery(completion: @escaping (Error?) -> Void) {
        let readTypes = HealthDataTypes.allReadTypes
        var remaining = readTypes.count
        var firstError: Error?

        for type in readTypes {
            store.enableBackgroundDelivery(for: type, frequency: .immediate) { _, error in
                if let error = error { firstError = error }
                remaining -= 1
                if remaining == 0 { completion(firstError) }
            }
        }
        if readTypes.isEmpty { completion(nil) }
    }

    // MARK: - Sample counts (for status display)

    func sampleCount(for type: HKSampleType) async -> Int {
        await withCheckedContinuation { continuation in
            let query = HKSampleQuery(
                sampleType: type,
                predicate: nil,
                limit: HKObjectQueryNoLimit,
                sortDescriptors: nil
            ) { _, samples, _ in
                continuation.resume(returning: samples?.count ?? 0)
            }
            store.execute(query)
        }
    }
}

// MARK: - Helper extensions

extension HKQuantitySample {
    var sourceBundleID: String { sourceRevision.source.bundleIdentifier }
    var sourceDisplayName: String { sourceRevision.source.name }
    var deviceName: String? { device?.name }

    func jsonMetadata() -> String? {
        guard let meta = metadata, !meta.isEmpty else { return nil }
        let simplified = meta.compactMapValues { v -> String? in
            if let s = v as? String { return s }
            if let n = v as? NSNumber { return n.stringValue }
            return "\(v)"
        }
        return (try? JSONSerialization.data(withJSONObject: simplified))
            .flatMap { String(data: $0, encoding: .utf8) }
    }
}

extension HKCategorySample {
    var sourceBundleID: String { sourceRevision.source.bundleIdentifier }
    var sourceDisplayName: String { sourceRevision.source.name }
    var deviceName: String? { device?.name }
}

extension HKWorkout {
    var sourceBundleID: String { sourceRevision.source.bundleIdentifier }
    var sourceDisplayName: String { sourceRevision.source.name }
    var deviceName: String? { device?.name }

    var activityTypeName: String {
        switch workoutActivityType {
        case .americanFootball: return "American Football"
        case .archery: return "Archery"
        case .australianFootball: return "Australian Football"
        case .badminton: return "Badminton"
        case .baseball: return "Baseball"
        case .basketball: return "Basketball"
        case .bowling: return "Bowling"
        case .boxing: return "Boxing"
        case .climbing: return "Climbing"
        case .cricket: return "Cricket"
        case .crossTraining: return "Cross Training"
        case .curling: return "Curling"
        case .cycling: return "Cycling"
        case .dance: return "Dance"
        case .elliptical: return "Elliptical"
        case .equestrianSports: return "Equestrian"
        case .fencing: return "Fencing"
        case .fishing: return "Fishing"
        case .functionalStrengthTraining: return "Functional Strength"
        case .golf: return "Golf"
        case .gymnastics: return "Gymnastics"
        case .handball: return "Handball"
        case .hiking: return "Hiking"
        case .hockey: return "Hockey"
        case .hunting: return "Hunting"
        case .lacrosse: return "Lacrosse"
        case .martialArts: return "Martial Arts"
        case .mindAndBody: return "Mind & Body"
        case .mixedCardio: return "Mixed Cardio"
        case .paddleSports: return "Paddle Sports"
        case .play: return "Play"
        case .preparationAndRecovery: return "Recovery"
        case .racquetball: return "Racquetball"
        case .rowing: return "Rowing"
        case .rugby: return "Rugby"
        case .running: return "Running"
        case .sailing: return "Sailing"
        case .skatingSports: return "Skating"
        case .snowSports: return "Snow Sports"
        case .soccer: return "Soccer"
        case .softball: return "Softball"
        case .squash: return "Squash"
        case .stairClimbing: return "Stair Climbing"
        case .surfingSports: return "Surfing"
        case .swimming: return "Swimming"
        case .tableTennis: return "Table Tennis"
        case .tennis: return "Tennis"
        case .trackAndField: return "Track & Field"
        case .traditionalStrengthTraining: return "Strength Training"
        case .volleyball: return "Volleyball"
        case .walking: return "Walking"
        case .waterFitness: return "Water Fitness"
        case .waterPolo: return "Water Polo"
        case .waterSports: return "Water Sports"
        case .wrestling: return "Wrestling"
        case .yoga: return "Yoga"
        case .highIntensityIntervalTraining: return "HIIT"
        case .jumpRope: return "Jump Rope"
        case .kickboxing: return "Kickboxing"
        case .pilates: return "Pilates"
        case .snowboarding: return "Snowboarding"
        case .stairs: return "Stairs"
        case .stepTraining: return "Step Training"
        case .wheelchairWalkPace: return "Wheelchair Walk"
        case .wheelchairRunPace: return "Wheelchair Run"
        case .taiChi: return "Tai Chi"
        case .mixedMetabolicCardioTraining: return "Metabolic Cardio"
        case .discSports: return "Disc Sports"
        case .fitnessGaming: return "Fitness Gaming"
        case .cardioDance: return "Cardio Dance"
        case .socialDance: return "Social Dance"
        case .pickleball: return "Pickleball"
        case .cooldown: return "Cooldown"
        case .danceInspiredTraining: return "Dance Inspired Training"
        case .barre: return "Barre"
        case .coreTraining: return "Core Training"
        case .crossCountrySkiing: return "Cross Country Skiing"
        case .downhillSkiing: return "Downhill Skiing"
        case .flexibility: return "Flexibility"
        case .handCycling: return "Hand Cycling"
        case .swimBikeRun: return "Triathlon"
        case .transition: return "Transition"
        case .underwaterDiving: return "Underwater Diving"
        case .other: return "Other"
        @unknown default: return "Workout"
        }
    }
}

// MARK: - Medication identity

/// A stable string id for a medication, the same for the medication and its
/// doses on every sync. HealthKit gives none: `HKHealthConceptIdentifier`
/// exposes only its domain, and does not compare equal to itself from Swift.
/// Its secure-coding archive holds the whole identifier, so the id is a digest
/// of the archive's string values (sorted, so the archive's layout does not
/// matter).
enum MedicationIdentity {
    enum Failure: LocalizedError {
        case unreadable
        var errorDescription: String? { "A medication's identifier could not be read" }
    }

    @available(iOS 26, *)
    static func id(_ identifier: HKHealthConceptIdentifier) throws -> String {
        let data = try NSKeyedArchiver.archivedData(withRootObject: identifier, requiringSecureCoding: true)
        guard let plist = try PropertyListSerialization.propertyList(from: data, format: nil) as? [String: Any],
              let objects = plist["$objects"] as? [Any] else { throw Failure.unreadable }
        let values = objects.compactMap { $0 as? String }.filter { $0 != "$null" }.sorted()
        guard !values.isEmpty else { throw Failure.unreadable }
        let digest = SHA256.hash(data: Data(values.joined(separator: "\u{1F}").utf8))
        return digest.prefix(16).map { String(format: "%02x", $0) }.joined()
    }
}
