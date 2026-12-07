import SwiftUI
import VisionKit

/// Camera view that looks for the QR code `ifetch serve --phone` prints.
struct CodeScanner: UIViewControllerRepresentable {
    /// Whether this device can scan at all (not the simulator, camera allowed).
    @MainActor static var isUsable: Bool { DataScannerViewController.isSupported && DataScannerViewController.isAvailable }

    /// Called with each code's text until it returns true.
    let onCode: (String) -> Bool

    func makeCoordinator() -> Coordinator { Coordinator(onCode: onCode) }

    func makeUIViewController(context: Context) -> DataScannerViewController {
        let scanner = DataScannerViewController(recognizedDataTypes: [.barcode(symbologies: [.qr])],
                                                qualityLevel: .balanced, isHighlightingEnabled: true)
        scanner.delegate = context.coordinator
        try? scanner.startScanning()
        return scanner
    }

    func updateUIViewController(_ controller: DataScannerViewController, context: Context) {}

    static func dismantleUIViewController(_ controller: DataScannerViewController, coordinator: Coordinator) {
        controller.stopScanning()
    }

    final class Coordinator: NSObject, DataScannerViewControllerDelegate {
        let onCode: (String) -> Bool
        private var finished = false
        init(onCode: @escaping (String) -> Bool) { self.onCode = onCode }

        func dataScanner(_ scanner: DataScannerViewController, didAdd added: [RecognizedItem], allItems: [RecognizedItem]) {
            guard !finished else { return }
            for case .barcode(let code) in added {
                if let text = code.payloadStringValue, onCode(text) { finished = true; scanner.stopScanning(); return }
            }
        }
    }
}

struct CodeScannerSheet: View {
    @Environment(\.dismiss) private var dismiss
    let onLink: (String) -> Void
    @State private var hint = "Point the camera at the code in the terminal window."

    var body: some View {
        NavigationStack {
            CodeScanner { text in
                guard RemoteEndpoint.parse(text) != nil else {
                    hint = "That code is not from iFetch. Look for the one printed by “ifetch serve --phone”."
                    return false
                }
                onLink(text)
                dismiss()
                return true
            }
            .ignoresSafeArea(edges: .bottom)
            .overlay(alignment: .bottom) {
                Text(hint).font(.subheadline).multilineTextAlignment(.center)
                    .padding().frame(maxWidth: .infinity).background(.regularMaterial)
            }
            .navigationTitle("Scan Code")
            .navigationBarTitleDisplayMode(.inline)
            .toolbar { ToolbarItem(placement: .cancellationAction) { Button("Cancel") { dismiss() } } }
        }
    }
}
