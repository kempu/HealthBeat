import SwiftUI

// The Health app keeps the strength the user typed when adding a medication
// ("5 mg"), but gives it to no other app: a dose reaches Health Beat only as a
// count of tablets. EA keeps the strength instead, and Health Beat asks the user
// once for each medication taken now that EA has none for. The list, the units
// and what to ask all come from EA, the one place the strength is kept.

/// What EA keeps for the medications taken now.
struct MedicationStrengths: Decodable, Sendable {
    struct Medication: Decodable, Sendable, Identifiable, Equatable {
        let id: String
        let name: String
        let form: String?
        let strengthAmount: Double?
        let strengthUnit: String?
        /// "5 mg", or nil while EA knows none.
        let strength: String?
        /// "you" (entered here) or "agent" (told to an agent in chat).
        let enteredBy: String?
        /// The user answered "I don't know".
        let unknown: Bool
        /// EA has no strength and the user hasn't answered yet.
        let ask: Bool

        enum CodingKeys: String, CodingKey {
            case id = "medication_id", name, form, strength, unknown, ask
            case strengthAmount = "strength_amount", strengthUnit = "strength_unit", enteredBy = "entered_by"
        }

        /// "one tablet", "one puff"; nil for forms not counted in units.
        var oneUnit: String? {
            switch form {
            case "tablet": "one tablet"
            case "capsule": "one capsule"
            case "injection": "one injection"
            case "drops": "one drop"
            case "spray": "one spray"
            case "patch": "one patch"
            case "suppository": "one suppository"
            case "inhaler": "one puff"
            default: nil
            }
        }
    }

    let medications: [Medication]
    let units: [String]
}

@MainActor
final class MedicationStrengthStore: ObservableObject {
    static let shared = MedicationStrengthStore()

    enum LoadState: Equatable { case idle, loading, loaded, failed(String) }

    @Published private(set) var medications: [MedicationStrengths.Medication] = []
    @Published private(set) var units: [String] = []
    @Published private(set) var state: LoadState = .idle

    /// Medications Health Beat still has to ask about.
    var toAsk: [MedicationStrengths.Medication] { medications.filter(\.ask) }

    /// Strengths live on EA, so there is nothing to show without it.
    var isAvailable: Bool { EAConfig.load().isConfigured }

    func refresh() async {
        guard isAvailable else {
            medications = []
            state = .idle
            return
        }
        if state != .loaded { state = .loading }
        do {
            apply(try await EAService(config: EAConfig.load()).medicationStrengths())
        } catch {
            state = .failed(error.localizedDescription)
        }
    }

    func save(_ medication: MedicationStrengths.Medication, amount: Double, unit: String) async throws {
        apply(try await EAService(config: EAConfig.load()).setMedicationStrength(id: medication.id, amount: amount, unit: unit))
    }

    func markUnknown(_ medication: MedicationStrengths.Medication) async throws {
        apply(try await EAService(config: EAConfig.load()).medicationStrengthUnknown(id: medication.id))
    }

    private func apply(_ result: MedicationStrengths) {
        medications = result.medications
        units = result.units
        state = .loaded
    }
}

// MARK: - Settings → Medication Strengths

struct MedicationStrengthsView: View {
    @ObservedObject private var store = MedicationStrengthStore.shared
    @State private var editing: MedicationStrengths.Medication?

    var body: some View {
        List {
            switch store.state {
            case .idle, .loading where store.medications.isEmpty:
                HStack { Spacer(); ProgressView(); Spacer() }
                    .listRowBackground(Color.clear)
            case .failed(let message) where store.medications.isEmpty:
                ContentUnavailableView {
                    Label("Couldn't Load Medications", systemImage: "exclamationmark.triangle")
                } description: {
                    Text(message)
                } actions: {
                    Button("Try Again") { Task { await store.refresh() } }
                }
            default:
                if store.medications.isEmpty {
                    ContentUnavailableView(
                        "No Medications Yet",
                        systemImage: "pills",
                        description: Text("The medications you track in the Health app appear here after the next sync.")
                    )
                } else {
                    Section {
                        ForEach(store.medications) { medication in
                            Button { editing = medication } label: { row(medication) }
                                .buttonStyle(.plain)
                        }
                    } footer: {
                        Text("The Health app doesn't share how strong a medication is with other apps. With the strength, EA reads each dose as an amount: 2 tablets · 10 mg.")
                    }
                }
            }
        }
        .navigationTitle("Medication Strengths")
        .navigationBarTitleDisplayMode(.inline)
        .task { await store.refresh() }
        .refreshable { await store.refresh() }
        .sheet(item: $editing) { medication in
            MedicationStrengthEditor(medication: medication)
        }
    }

    private func row(_ medication: MedicationStrengths.Medication) -> some View {
        HStack(spacing: 12) {
            VStack(alignment: .leading, spacing: 2) {
                Text(medication.name)
                    .font(.body)
                if let form = medication.form {
                    Text(form.capitalized)
                        .font(.caption)
                        .foregroundStyle(.secondary)
                }
            }
            Spacer()
            Group {
                if let strength = medication.strength {
                    Text(strength).foregroundStyle(.primary)
                } else if medication.unknown {
                    Text("Not known").foregroundStyle(.secondary)
                } else {
                    Text("Add").foregroundStyle(.tint)
                }
            }
            .font(.body.monospacedDigit())
            Image(systemName: "chevron.right")
                .font(.caption.weight(.semibold))
                .foregroundStyle(.tertiary)
        }
        .contentShape(Rectangle())
    }
}

// MARK: - Editing one strength

struct MedicationStrengthEditor: View {
    let medication: MedicationStrengths.Medication
    @ObservedObject private var store = MedicationStrengthStore.shared
    @Environment(\.dismiss) private var dismiss
    @State private var amount = ""
    @State private var unit = "mg"
    @State private var busy = false
    @State private var error: String?
    @State private var saved = 0

    var body: some View {
        NavigationStack {
            Form {
                StrengthFields(medication: medication, amount: $amount, unit: $unit, units: store.units)

                if let error {
                    Section {
                        Label(error, systemImage: "exclamationmark.triangle.fill")
                            .foregroundStyle(.red)
                            .font(.callout)
                    }
                }

                Section {
                    Button(medication.strength == nil ? "I Don't Know" : "Remove Strength", role: medication.strength == nil ? nil : .destructive) {
                        run { try await store.markUnknown(medication) }
                    }
                    .disabled(busy)
                } footer: {
                    Text(medication.strength == nil
                         ? "Health Beat won't ask about this medication again. You can add its strength here any time."
                         : "EA forgets the strength, and doses read as counts again.")
                }
            }
            .navigationTitle(medication.name)
            .navigationBarTitleDisplayMode(.inline)
            .toolbar {
                ToolbarItem(placement: .cancellationAction) {
                    Button("Cancel") { dismiss() }.disabled(busy)
                }
                ToolbarItem(placement: .confirmationAction) {
                    if busy {
                        ProgressView()
                    } else {
                        Button("Save") {
                            guard let value = StrengthFields.number(amount) else { return }
                            run { try await store.save(medication, amount: value, unit: unit) }
                        }
                        .disabled(StrengthFields.number(amount) == nil)
                    }
                }
            }
            .onAppear {
                if let a = medication.strengthAmount { amount = StrengthFields.text(a) }
                if let u = medication.strengthUnit { unit = u }
            }
            .sensoryFeedback(.success, trigger: saved)
        }
        .presentationDetents([.medium, .large])
        .interactiveDismissDisabled(busy)
    }

    private func run(_ action: @escaping () async throws -> Void) {
        busy = true
        error = nil
        Task {
            do {
                try await action()
                saved += 1
                dismiss()
            } catch {
                self.error = error.localizedDescription
            }
            busy = false
        }
    }
}

/// The amount and unit of one strength, shared by the editor and the questions.
struct StrengthFields: View {
    let medication: MedicationStrengths.Medication
    @Binding var amount: String
    @Binding var unit: String
    let units: [String]
    @FocusState private var focused: Bool

    var body: some View {
        Section {
            HStack {
                TextField("5", text: $amount)
                    .keyboardType(.decimalPad)
                    .focused($focused)
                    .font(.title3.monospacedDigit())
                Picker("Unit", selection: $unit) {
                    ForEach(units, id: \.self) { Text($0).tag($0) }
                }
                .labelsHidden()
                .pickerStyle(.menu)
                .fixedSize()
            }
        } header: {
            Text(medication.oneUnit.map { "Strength of \($0)" } ?? "Strength")
        } footer: {
            Text("As it says on the pack or in the Health app, for example 5 mg.")
        }
        .onAppear { focused = true }
    }

    /// The number typed, in the phone's decimal style ("2,5" or "2.5"), when above zero.
    static func number(_ text: String) -> Double? {
        let cleaned = text.trimmingCharacters(in: .whitespaces).replacingOccurrences(of: ",", with: ".")
        guard let value = Double(cleaned), value > 0, value.isFinite else { return nil }
        return value
    }

    static func text(_ value: Double) -> String {
        value.formatted(.number.precision(.fractionLength(0...4)).grouping(.never))
    }
}

// MARK: - Asking, from the Sync tab

/// Asks for each medication EA has no strength for, one at a time.
struct MedicationStrengthQuestions: View {
    @ObservedObject private var store = MedicationStrengthStore.shared
    @Environment(\.dismiss) private var dismiss
    @Environment(\.accessibilityReduceMotion) private var reduceMotion
    /// Fixed when the sheet opens, so answering doesn't reshuffle the steps.
    @State private var queue: [MedicationStrengths.Medication] = []
    @State private var index = 0
    @State private var amount = ""
    @State private var unit = "mg"
    @State private var busy = false
    @State private var error: String?
    @State private var finished = false

    var body: some View {
        NavigationStack {
            Group {
                if finished {
                    done
                } else if let medication = current {
                    Form {
                        StrengthFields(medication: medication, amount: $amount, unit: $unit, units: store.units)
                            .id(medication.id)
                        if let error {
                            Section {
                                Label(error, systemImage: "exclamationmark.triangle.fill")
                                    .foregroundStyle(.red)
                                    .font(.callout)
                            }
                        }
                        Section {
                            Button("I Don't Know") { answer(medication, known: false) }
                                .disabled(busy)
                        } footer: {
                            Text("The Health app doesn't share how strong a medication is with other apps. With the strength, EA reads each dose as an amount: 2 tablets · 10 mg.")
                        }
                    }
                    .transition(reduceMotion ? .opacity : .asymmetric(insertion: .move(edge: .trailing), removal: .move(edge: .leading)).combined(with: .opacity))
                    .id(index)
                    .navigationTitle(medication.name)
                    .toolbar {
                        ToolbarItem(placement: .confirmationAction) {
                            if busy {
                                ProgressView()
                            } else {
                                Button(index + 1 < queue.count ? "Next" : "Done") { answer(medication, known: true) }
                                    .disabled(StrengthFields.number(amount) == nil)
                            }
                        }
                        ToolbarItem(placement: .principal) {
                            VStack(spacing: 0) {
                                Text(medication.name).font(.headline).lineLimit(1)
                                if queue.count > 1 {
                                    Text("\(index + 1) of \(queue.count)")
                                        .font(.caption).foregroundStyle(.secondary)
                                        .contentTransition(.numericText())
                                }
                            }
                        }
                    }
                }
            }
            .navigationBarTitleDisplayMode(.inline)
            .toolbar {
                ToolbarItem(placement: .cancellationAction) {
                    if !finished { Button("Later") { dismiss() }.disabled(busy) }
                }
            }
        }
        .presentationDetents([.medium, .large])
        .interactiveDismissDisabled(busy)
        .sensoryFeedback(.success, trigger: finished)
        .onAppear {
            queue = store.toAsk
            if queue.isEmpty { dismiss() }
        }
    }

    private var current: MedicationStrengths.Medication? {
        queue.indices.contains(index) ? queue[index] : nil
    }

    private var done: some View {
        VStack(spacing: 12) {
            Image(systemName: "checkmark.circle.fill")
                .font(.system(size: 56))
                .foregroundStyle(.green)
                .symbolEffect(.bounce, options: .nonRepeating, value: finished)
            Text("All Set")
                .font(.title3.weight(.semibold))
            Text("EA now reads these doses as amounts.")
                .font(.callout)
                .foregroundStyle(.secondary)
        }
        .frame(maxWidth: .infinity, maxHeight: .infinity)
        .transition(.scale(scale: 0.9).combined(with: .opacity))
        .task {
            try? await Task.sleep(for: .seconds(1.4))
            dismiss()
        }
    }

    private func answer(_ medication: MedicationStrengths.Medication, known: Bool) {
        let value = StrengthFields.number(amount)
        if known && value == nil { return }
        busy = true
        error = nil
        Task {
            do {
                if known, let value {
                    try await store.save(medication, amount: value, unit: unit)
                } else {
                    try await store.markUnknown(medication)
                }
                withAnimation(reduceMotion ? .easeInOut(duration: 0.2) : .spring(duration: 0.4)) {
                    amount = ""
                    if index + 1 < queue.count { index += 1 } else { finished = true }
                }
            } catch {
                self.error = error.localizedDescription
            }
            busy = false
        }
    }
}
