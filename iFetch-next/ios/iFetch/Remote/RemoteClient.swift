import Foundation

// A client for `ifetch serve`, written against docs/webui-api.md in the main
// iFetch repository. The phone never sees the Apple ID password: the server
// reads it from its own keyring. The only credential sent is the 2FA code.

struct RemoteEndpoint: Equatable, Sendable {
    let base: URL
    let token: String

    /// Accepts the URL `ifetch serve` prints, e.g. `http://nas.local:8765/?t=abc…`.
    static func parse(_ text: String) -> RemoteEndpoint? {
        let trimmed = text.trimmingCharacters(in: .whitespacesAndNewlines)
        guard var components = URLComponents(string: trimmed),
              let scheme = components.scheme?.lowercased(), scheme == "http" || scheme == "https",
              let host = components.host, !host.isEmpty, components.user == nil, components.password == nil,
              let token = components.queryItems?.first(where: { $0.name == "t" })?.value, token.count >= 16 else { return nil }
        components.queryItems = nil
        components.fragment = nil
        components.path = ""
        guard let base = components.url else { return nil }
        return RemoteEndpoint(base: base, token: token)
    }

    var displayHost: String {
        guard let host = base.host else { return base.absoluteString }
        return base.port.map { "\(host):\($0)" } ?? host
    }
}

struct RemoteState: Decodable, Equatable, Sendable {
    struct Auth: Decodable, Equatable, Sendable {
        let state: String
        let email: String?
        let message: String?
        let expiresInDays: Double?
    }
    struct Paths: Decodable, Equatable, Sendable {
        let defaultLocal: String?
        let icloudDrive: String?
    }
    let version: String?
    let auth: Auth
    let job: RemoteJob?
    let last: RemoteJob?
    let paths: Paths?
}

struct RemoteJob: Decodable, Equatable, Identifiable, Sendable {
    struct Progress: Decodable, Equatable, Sendable {
        let filesDone: Int?
        let filesTotal: Int?
        let bytesDone: Int64?
        let bytesTotal: Int64?
        let skipped: Int?
        let failed: Int?
        let current: String?
    }
    let id: String
    let kind: String
    let state: String
    let label: String?
    let message: String?
    let progress: Progress?
    /// Present once a check has finished.
    let result: RemoteReport?

    /// Nil while the server does not know the total; the UI must not invent one.
    var fraction: Double? {
        if let done = progress?.bytesDone, let total = progress?.bytesTotal, total > 0 { return min(1, Double(done) / Double(total)) }
        if let done = progress?.filesDone, let total = progress?.filesTotal, total > 0 { return min(1, Double(done) / Double(total)) }
        return nil
    }
}

/// The parts of the server's two reports the app shows. Every field is
/// optional and decoded leniently: an unexpected report must never make the
/// whole state unreadable.
struct RemoteReport: Decodable, Equatable, Sendable {
    struct Totals: Decodable, Equatable, Sendable {
        let files: Int?
        let evictedFiles: Int?
        let evictedBytes: Int64?
        let evictedUnknownSize: Int?
    }
    struct Breaker: Decodable, Equatable, Sendable {
        let tripped: Bool?
        let reason: String?
        let detail: String?
    }
    struct Item: Decodable, Equatable, Sendable {
        let path: String
        let size: Int64?
        let classification: String?
        let purgeDeadlineBeforeIso: String?
    }
    // "Only in iCloud" check
    var complete: Bool?
    var totals: Totals?
    var evicted: [Item]?
    // "Deleted from iCloud" check
    var refused: Bool?
    var breaker: Breaker?
    var items: [Item]?
    var totalBytes: Int64?
    var soonestPurgeDeadlineBeforeIso: String?

    private enum Keys: String, CodingKey { case complete, totals, evicted, refused, breaker, items, totalBytes, soonestPurgeDeadlineBeforeIso }

    init(from decoder: Decoder) throws {
        guard let c = try? decoder.container(keyedBy: Keys.self) else { return }
        complete = try? c.decode(Bool.self, forKey: .complete)
        totals = try? c.decode(Totals.self, forKey: .totals)
        evicted = (try? c.decode(LossyArray<Item>.self, forKey: .evicted))?.items
        refused = try? c.decode(Bool.self, forKey: .refused)
        breaker = try? c.decode(Breaker.self, forKey: .breaker)
        items = (try? c.decode(LossyArray<Item>.self, forKey: .items))?.items
        totalBytes = try? c.decode(Int64.self, forKey: .totalBytes)
        soonestPurgeDeadlineBeforeIso = try? c.decode(String.self, forKey: .soonestPurgeDeadlineBeforeIso)
    }
}

struct RemoteListing: Decodable, Equatable, Sendable {
    struct Item: Decodable, Equatable, Identifiable, Sendable {
        var id: String { name }
        let name: String
        let kind: String
        let size: Int64?
    }
    let path: String
    let parent: String?
    let entries: [Item]
}

enum RemoteError: LocalizedError, Equatable {
    case notRecognised
    case server(String)
    case unreachable(String)

    var errorDescription: String? {
        switch self {
        case .notRecognised:
            return "The server did not accept this link. If `ifetch serve` was restarted, it printed a new one. Otherwise start it with --allow-host and the name or address you connect to."
        case .server(let message): return message
        case .unreachable(let detail): return "Could not reach the server. \(detail)"
        }
    }
}

struct RemoteClient: Sendable {
    let endpoint: RemoteEndpoint
    private let session: URLSession

    init(endpoint: RemoteEndpoint, session: URLSession? = nil) {
        self.endpoint = endpoint
        if let session { self.session = session } else {
            let configuration = URLSessionConfiguration.ephemeral
            configuration.httpShouldSetCookies = false
            configuration.httpCookieAcceptPolicy = .never
            configuration.timeoutIntervalForRequest = 20
            self.session = URLSession(configuration: configuration, delegate: RefuseRedirects(), delegateQueue: nil)
        }
    }

    func state() async throws -> RemoteState { try await send("GET", "/api/state") }

    func browse(_ path: String) async throws -> RemoteListing {
        try await send("GET", "/api/browse", query: path.isEmpty ? [] : [URLQueryItem(name: "path", value: path)])
    }

    func startSignIn(email: String) async throws { let _: Reply = try await send("POST", "/api/auth/start", body: ["email": email]) }
    func submitCode(_ code: String) async throws { let _: Reply = try await send("POST", "/api/auth/2fa", body: ["code": code]) }
    func signOut() async throws { let _: Reply = try await send("POST", "/api/auth/signout", body: [:]) }
    func cancel() async throws { let _: Reply = try await send("POST", "/api/cancel", body: [:]) }

    func download(icloudPath: String, localPath: String) async throws {
        let _: Reply = try await send("POST", "/api/download", body: ["icloud_path": icloudPath, "local_path": localPath])
    }

    /// Which files in the computer's iCloud Drive folder exist only on Apple's servers.
    func checkOnlyInICloud(localPath: String) async throws {
        let _: Reply = try await send("POST", "/api/guard", body: ["local_path": localPath])
    }

    /// Which backed-up files have since disappeared from iCloud.
    func checkDeletedFromICloud(localPath: String) async throws {
        let _: Reply = try await send("POST", "/api/vanish", body: ["local_path": localPath])
    }

    private struct Reply: Decodable { let ok: Bool?; let error: String? }

    func request(_ method: String, _ path: String, query: [URLQueryItem] = [], body: [String: String]? = nil) throws -> URLRequest {
        var components = URLComponents(url: endpoint.base, resolvingAgainstBaseURL: false)!
        components.path = path
        if !query.isEmpty { components.queryItems = query }
        var request = URLRequest(url: components.url!)
        request.httpMethod = method
        // The cookie is how the server authorises every request after the first.
        request.setValue("ifetch_webui=\(endpoint.token)", forHTTPHeaderField: "Cookie")
        if let body {
            request.httpBody = try JSONSerialization.data(withJSONObject: body)
            request.setValue("application/json", forHTTPHeaderField: "Content-Type")
        }
        return request
    }

    private func send<T: Decodable>(_ method: String, _ path: String, query: [URLQueryItem] = [], body: [String: String]? = nil) async throws -> T {
        let data: Data
        let response: URLResponse
        do { (data, response) = try await session.data(for: request(method, path, query: query, body: body)) } catch {
            throw RemoteError.unreachable(error.localizedDescription)
        }
        return try RemoteClient.decode(data, status: (response as? HTTPURLResponse)?.statusCode ?? 0)
    }

    static func decode<T: Decodable>(_ data: Data, status: Int) throws -> T {
        let decoder = JSONDecoder()
        decoder.keyDecodingStrategy = .convertFromSnakeCase
        guard (200..<300).contains(status) else {
            if let reply = try? decoder.decode(Reply.self, from: data), let message = reply.error { throw RemoteError.server(message) }
            // Unauthorised requests get a bare 404 by design.
            if status == 404 { throw RemoteError.notRecognised }
            throw RemoteError.server("The server answered with status \(status).")
        }
        if let reply = try? decoder.decode(Reply.self, from: data), reply.ok == false {
            throw RemoteError.server(reply.error ?? "The server refused the request.")
        }
        do { return try decoder.decode(T.self, from: data) } catch {
            throw RemoteError.server("The server sent a reply this version of the app does not understand.")
        }
    }
}

private final class RefuseRedirects: NSObject, URLSessionTaskDelegate {
    func urlSession(_ session: URLSession, task: URLSessionTask, willPerformHTTPRedirection response: HTTPURLResponse,
                    newRequest request: URLRequest, completionHandler: @escaping (URLRequest?) -> Void) {
        completionHandler(nil)
    }
}

@MainActor
final class RemoteModel: ObservableObject {
    @Published private(set) var endpoint: RemoteEndpoint?
    @Published private(set) var state: RemoteState?
    @Published private(set) var error: String?
    @Published private(set) var busy = false
    /// Why the last thing the user asked for failed. Kept until they try again,
    /// because the two-second status poll would otherwise wipe it off the screen.
    @Published private(set) var actionError: String?

    private var client: RemoteClient?
    private var poller: Task<Void, Never>?
    private static let urlKey = "remoteBaseURL"
    private static let account = "server-token"

    init() {
        if let text = UserDefaults.standard.string(forKey: Self.urlKey), let base = URL(string: text),
           let token = Keychain.get(account: Self.account) {
            adopt(RemoteEndpoint(base: base, token: token))
        }
    }

    private func adopt(_ endpoint: RemoteEndpoint) {
        self.endpoint = endpoint
        client = RemoteClient(endpoint: endpoint)
    }

    func connect(_ text: String) async {
        guard let parsed = RemoteEndpoint.parse(text) else {
            error = "That does not look like the link `ifetch serve` prints. It starts with http:// or https:// and ends with ?t= followed by a long code."
            return
        }
        busy = true
        defer { busy = false }
        do {
            state = try await RemoteClient(endpoint: parsed).state()
            error = nil
            UserDefaults.standard.set(parsed.base.absoluteString, forKey: Self.urlKey)
            Keychain.set(parsed.token, account: Self.account)
            adopt(parsed)
        } catch { self.error = error.localizedDescription }
    }

    func disconnect() {
        stopPolling()
        UserDefaults.standard.removeObject(forKey: Self.urlKey)
        Keychain.set(nil, account: Self.account)
        endpoint = nil
        client = nil
        state = nil
        error = nil
        actionError = nil
    }

    func startPolling() {
        guard poller == nil, client != nil else { return }
        poller = Task { [weak self] in
            while !Task.isCancelled {
                await self?.refresh()
                try? await Task.sleep(nanoseconds: 2_000_000_000)
            }
        }
    }

    func stopPolling() { poller?.cancel(); poller = nil }

    func refresh() async {
        guard let client else { return }
        do { state = try await client.state(); error = nil } catch { self.error = error.localizedDescription }
    }

    /// Runs one server action, then refreshes so the screen reflects it.
    func perform(_ action: @escaping (RemoteClient) async throws -> Void) async {
        guard let client else { return }
        busy = true
        actionError = nil
        defer { busy = false }
        do { try await action(client) } catch { actionError = error.localizedDescription }
        await refresh()
    }

    func browse(_ path: String) async throws -> RemoteListing {
        guard let client else { throw RemoteError.unreachable("Not connected.") }
        return try await client.browse(path)
    }
}
