import XCTest

/// Drives the real app in the simulator. `-reset -demo` gives every test a
/// clean install with two sample backups (one plain copy, one snapshots).
final class FlowTests: XCTestCase {
    var app: XCUIApplication!

    override func setUp() {
        continueAfterFailure = false
        app = XCUIApplication()
    }

    func launch(_ arguments: [String] = ["-reset", "-demo"]) {
        app.launchArguments = arguments
        app.launch()
    }

    func wait(_ element: XCUIElement, _ seconds: TimeInterval = 15, file: StaticString = #filePath, line: UInt = #line) {
        XCTAssertTrue(element.waitForExistence(timeout: seconds), "missing: \(element)", file: file, line: line)
    }

    /// A tab: in the bottom tab bar on iPhone, in the top bar on iPad.
    func tab(_ name: String) -> XCUIElement {
        let inTabBar = app.tabBars.buttons[name]
        return inTabBar.exists ? inTabBar : app.buttons.matching(identifier: name).firstMatch
    }

    func text(containing fragment: String) -> XCUIElement {
        app.staticTexts.containing(NSPredicate(format: "label CONTAINS[c] %@", fragment)).firstMatch
    }

    func testFirstLaunchExplainsItselfThenShowsEmptyState() {
        launch(["-reset"])
        wait(text(containing: "A second copy of your files"))
        app.buttons["Get Started"].tap()
        // Onboarding leads straight into creating the first backup.
        wait(app.navigationBars["New Backup"])
        XCTAssertFalse(app.buttons["Save"].isEnabled, "Save must wait for a folder to be chosen")
        app.buttons["Cancel"].tap()
        wait(text(containing: "No backups yet"))
    }

    func testBackUpAllThenSecondRunCopiesNothing() {
        launch()
        app.buttons["Back Up All"].tap()
        wait(text(containing: "6 files copied"))
        wait(text(containing: "3 files copied"))

        app.buttons["Back Up All"].tap()
        let upToDate = app.staticTexts.matching(NSPredicate(format: "label CONTAINS %@", "already up to date"))
        wait(upToDate.element(boundBy: 1))

        tab("History").tap()
        XCTAssertEqual(app.staticTexts.matching(NSPredicate(format: "label CONTAINS %@", "already up to date")).count, 2)
        XCTAssertTrue(text(containing: "6 files copied").exists)
    }

    func testPlainCopyCanBeCheckedForDamage() {
        launch()
        app.buttons["Back Up All"].tap()
        wait(text(containing: "6 files copied"))
        app.staticTexts["iCloud Drive"].tap()
        app.buttons["Check Backup for Damage"].tap()
        wait(text(containing: "All 6 files match"))
        app.buttons["Done"].tap()
    }

    func testSnapshotCanBeCheckedAndDeleted() {
        launch()
        app.buttons["Back Up All"].tap()
        wait(text(containing: "3 files copied"))
        app.staticTexts["Work"].tap()
        let snapshot = app.buttons.containing(NSPredicate(format: "label CONTAINS %@", "3 files")).firstMatch
        wait(snapshot)

        snapshot.tap()
        app.buttons["Check for Damage"].tap()
        wait(text(containing: "All 3 files match"))
        app.buttons["Done"].tap()

        snapshot.tap()
        app.buttons["Delete…"].tap()
        app.buttons["Delete Snapshot"].tap()
        wait(text(containing: "489 KB freed"))
        app.buttons["Done"].tap()
        wait(text(containing: "No snapshots yet"))
    }

    func testIncludedItemsCanBeChangedAfterwards() {
        launch()
        app.staticTexts["iCloud Drive"].tap()
        app.staticTexts["Includes"].tap()
        wait(app.buttons["Include Documents"])
        app.buttons["Include Documents"].tap()
        app.navigationBars.buttons.firstMatch.tap()
        wait(text(containing: "1 selected"))
        app.buttons["Back Up Now"].tap()
        wait(text(containing: "3 files copied"))
    }

    func testRemovingABackupKeepsItOutOfTheList() {
        launch()
        app.staticTexts["Work"].tap()
        app.buttons["Remove This Backup…"].tap()
        app.buttons["Remove Backup"].tap()
        wait(app.navigationBars["Backups"])
        XCTAssertFalse(app.staticTexts["Work"].exists)
        XCTAssertTrue(app.staticTexts["iCloud Drive"].exists)
    }

    func testComputerTabRejectsABadLinkAndAnUnreachableServer() {
        launch()
        tab("Computer").tap()
        let field = app.textFields.firstMatch.exists ? app.textFields.firstMatch : app.textViews.firstMatch
        wait(field)
        field.tap()
        field.typeText("hello")
        app.buttons["Connect"].tap()
        wait(text(containing: "does not look like the link"))

        field.typeText(String(repeating: XCUIKeyboardKey.delete.rawValue, count: 5))
        field.typeText("http://127.0.0.1:1/?t=0123456789abcdefghij")
        app.buttons["Connect"].tap()
        wait(text(containing: "Could not reach the server"), 30)
    }

    func testSettingsAreReachable() {
        launch()
        tab("Settings").tap()
        wait(app.switches.firstMatch)
        XCTAssertTrue(text(containing: "Run iFetch Backups").exists)
    }

    // MARK: Through the system folder picker

    /// Chooses a folder in the Files picker. `nil` chooses the folder the
    /// picker opens in (On My iPhone › iFetch); a name opens that subfolder first.
    func pickFolder(_ name: String?) {
        // iPhone shows Recents/Browse tabs; iPad shows a sidebar instead.
        let browse = app.tabBars["DOC.browsingModeTabBar"].buttons["Browse"]
        let isPad = UIDevice.current.userInterfaceIdiom == .pad
        if !isPad { wait(browse); browse.tap() }
        // The picker reopens wherever it was last, so walk to the app's folder explicitly.
        let insideAppFolder = app.buttons["iFetch, Actions Menu"]
        for _ in 0..<6 where !insideAppFolder.waitForExistence(timeout: 2) {
            let container = app.cells["iFetch, Container"]
            let location = app.descendants(matching: .any).matching(NSPredicate(format: "label == %@ OR label == %@", "On My iPhone", "On My iPad")).firstMatch
            if container.exists { container.tap() } else if location.exists { location.tap() } else if browse.exists { browse.tap() }
        }
        wait(insideAppFolder)
        if let name {
            let cell = app.cells["\(name), Folder"]
            wait(cell)
            cell.tap()
            wait(app.buttons["\(name), Actions Menu"])
        }
        let open = app.buttons["Open"]
        wait(open)
        open.tap()
    }

    func testCreateBackupWithFoldersChosenInFiles() {
        launch()
        app.buttons["Back Up All"].tap()
        wait(text(containing: "3 files copied"))

        // The first backup's output is a real folder in Files; back that up as snapshots.
        app.buttons["New Backup"].firstMatch.tap()
        app.buttons["Folder"].tap()
        pickFolder("iCloud Drive")
        wait(app.staticTexts["Include"])
        app.swipeUp()
        app.staticTexts["Snapshots"].tap()
        app.buttons["Save"].tap()

        let start = app.buttons.matching(identifier: "Back Up Now")
        wait(start.element(boundBy: 2))
        start.element(boundBy: 2).tap()
        let copied = app.staticTexts.matching(NSPredicate(format: "label CONTAINS %@", "6 files copied"))
        wait(copied.element(boundBy: 1))
    }

    func testDestinationInsideSourceIsRefusedWhenSaving() {
        launch()
        app.buttons["Back Up All"].tap()
        wait(text(containing: "3 files copied"))
        app.buttons["New Backup"].firstMatch.tap()
        app.buttons["Folder"].tap()
        pickFolder(nil)
        wait(app.staticTexts["Include"])
        app.staticTexts["A drive, network share or cloud…"].tap()
        pickFolder("iCloud Drive")
        wait(app.buttons["Save"])
        app.buttons["Save"].tap()
        wait(text(containing: "inside the folder being backed up"))
    }

    func testSnapshotRestoresIntoAFolderChosenInFiles() {
        launch()
        app.buttons["Back Up All"].tap()
        wait(text(containing: "3 files copied"))
        app.staticTexts["Work"].tap()
        let snapshot = app.buttons.containing(NSPredicate(format: "label CONTAINS %@", "3 files")).firstMatch
        wait(snapshot)
        snapshot.tap()
        app.buttons["Restore to a Folder…"].tap()
        pickFolder(nil)
        wait(text(containing: "3 files are in the new folder"))
    }

    /// Links to a real `ifetch serve`. Run the server and pass its link in
    /// TEST_RUNNER_IFETCH_SERVER_LINK; skipped otherwise.
    func testComputerTabLinksToARunningServer() throws {
        guard let link = ProcessInfo.processInfo.environment["IFETCH_SERVER_LINK"], !link.isEmpty else {
            throw XCTSkip("IFETCH_SERVER_LINK not set")
        }
        launch()
        tab("Computer").tap()
        XCTAssertTrue(text(containing: "ifetch serve --phone").exists)
        let field = app.textFields.firstMatch.exists ? app.textFields.firstMatch : app.textViews.firstMatch
        wait(field)
        field.tap()
        field.typeText(link)
        app.buttons["Connect"].tap()
        // Only the linked screen has this button.
        wait(app.buttons["Sign In on the Computer"], 20)
        XCTAssertTrue(text(containing: "Your password is never typed here").exists)

        app.swipeUp()
        wait(text(containing: "127.0.0.1"))
        wait(app.buttons["Disconnect"])
        app.buttons["Disconnect"].tap()
        wait(text(containing: "ifetch serve --phone"))
    }
}
