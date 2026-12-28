import XCTest

extension FlowTests {
    func testBackupCanBePausedAndResumedFromTheScreen() {
        launch(["-reset", "-demo", "-slow"])
        app.staticTexts["iCloud Drive"].tap()
        app.buttons["Back Up Now"].tap()
        wait(app.buttons["Pause"])
        app.buttons["Pause"].tap()

        wait(app.buttons["Resume"])
        XCTAssertTrue(text(containing: "Paused at").exists)

        app.buttons["Resume"].tap()
        wait(text(containing: "files copied"), 40)
        XCTAssertFalse(app.buttons["Resume"].exists)
        app.buttons["Check Backup for Damage"].tap()
        wait(text(containing: "All 6 files match"))
    }

    func testARunCutOffByClosingTheAppIsReportedAndResumes() {
        launch(["-reset", "-demo", "-slow"])
        app.staticTexts["iCloud Drive"].tap()
        app.buttons["Back Up Now"].tap()
        wait(app.buttons["Pause"])
        app.terminate()

        launch(["-demo"])
        wait(text(containing: "Interrupted when iFetch was closed"))
        app.buttons["Resume"].firstMatch.tap()
        wait(text(containing: "files copied"), 30)
    }

    func testBackupCanBeEditedRenamedAndGivenExclusionsAndLimits() {
        launch()
        app.staticTexts["iCloud Drive"].tap()
        app.buttons["Edit"].tap()
        wait(app.navigationBars["Edit Backup"])

        let name = app.textFields["Name"]
        name.tap()
        name.typeText(" copy")
        let leaveOut = app.textFields["Leave out"].exists ? app.textFields["Leave out"] : app.textViews["Leave out"]
        leaveOut.tap()
        leaveOut.typeText("*.pdf, Scans")
        app.buttons["Save"].tap()

        wait(app.navigationBars["iCloud Drive copy"])
        wait(text(containing: "*.pdf, Scans"))
        app.buttons["Back Up Now"].tap()
        // Six sample files, minus two PDFs and the Scans folder.
        wait(text(containing: "3 files copied"))
    }

    func testPlainCopyRestoresIntoAFolderChosenInFiles() {
        launch()
        app.buttons["Back Up All"].tap()
        wait(text(containing: "6 files copied"))
        app.staticTexts["iCloud Drive"].tap()
        wait(text(containing: "Current copy"))
        XCTAssertTrue(text(containing: "6 files").exists)
        app.swipeUp()
        app.buttons["Restore to a Folder…"].tap()
        pickFolder(nil)
        wait(text(containing: "6 files are in the new folder"))
    }

    func testPhotoLibraryBacksUpAndSecondRunCopiesNothing() throws {
        launch(["-reset"])
        app.buttons["Get Started"].tap()
        wait(app.navigationBars["New Backup"])
        app.buttons["Photo Library"].tap()
        // The system asks once on a fresh simulator; `simctl privacy grant photos` skips it.
        let prompt = XCUIApplication(bundleIdentifier: "com.apple.springboard").buttons["Allow Full Access"]
        if prompt.waitForExistence(timeout: 3) { prompt.tap() }
        wait(text(containing: "Every photo and video"))
        app.buttons["Save"].tap()

        wait(app.staticTexts["Photos"])
        app.buttons["Back Up Now"].tap()
        wait(text(containing: "files copied"), 60)
        if text(containing: "0 files").exists { throw XCTSkip("this simulator has no photos") }

        app.buttons["Back Up Now"].tap()
        wait(text(containing: "already up to date"), 60)
    }

    func testSettingsOfferConditionsAndDiagnostics() {
        launch()
        tab("Settings").tap()
        XCTAssertTrue(app.switches["Only on Wi-Fi"].exists)
        XCTAssertTrue(app.switches["Only while charging"].exists)
        app.swipeUp()
        app.swipeUp()
        wait(app.buttons["Export Diagnostics"])
    }

    /// Apple's automated accessibility audit on every main screen, for what a
    /// VoiceOver or Switch Control user depends on: every control described,
    /// reachable, correctly typed and large enough to hit.
    ///
    /// Contrast, Dynamic Type and clipping are left out of the pass/fail: on
    /// these screens the audit flags the system's own navigation bar buttons,
    /// form labels and section footers, which the app does not draw. Those are
    /// checked by eye at the largest text size instead (see RELEASE.md).
    func testMainScreensPassTheAccessibilityAudit() throws {
        var found: [String] = []
        func audit(_ screen: String) throws {
            try app.performAccessibilityAudit(for: [.sufficientElementDescription, .hitRegion, .trait, .elementDetection]) { issue in
                // On iPad the editor is a form sheet: the screen behind it stays visible
                // but is hidden from VoiceOver on purpose, and element detection flags its text.
                if screen == "Editor", UIDevice.current.userInterfaceIdiom == .pad,
                   issue.auditType == .elementDetection, issue.element == nil { return true }
                found.append("\(screen): \(issue.compactDescription) [\(issue.element?.label ?? issue.element?.identifier ?? "?")]")
                return true
            }
        }
        launch()
        app.buttons["Back Up All"].tap()
        wait(text(containing: "3 files copied"))
        try audit("Backups")
        app.staticTexts["iCloud Drive"].tap()
        wait(app.buttons["Edit"])
        try audit("Detail")
        app.buttons["Edit"].tap()
        wait(app.navigationBars["Edit Backup"])
        try audit("Editor")
        app.buttons["Cancel"].tap()
        for name in ["History", "Computer", "Settings"] {
            tab(name).tap()
            try audit(name)
        }
        XCTAssertEqual(found, [], found.joined(separator: "\n"))
    }
}
