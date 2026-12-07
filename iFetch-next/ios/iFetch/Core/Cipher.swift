import Foundation
import CryptoKit
import CommonCrypto

/// Optional encryption for snapshot backups, for destinations someone else
/// controls (a shared NAS, another company's cloud).
///
/// An encrypted repository is a folder named `iFetchEncrypted`:
///
///     key.json                    salt and work factor for the passphrase; not secret
///     objects/<HMAC of the file's SHA-256>
///     snapshots/<UUID>.json.enc   the manifest, sealed
///     state/<name>.json           the app's cache, sealed
///
/// The passphrase is stretched with PBKDF2-HMAC-SHA256; two keys are derived
/// from the result with HKDF, one for contents and one for object names.
/// Files are sealed with AES-256-GCM in 1 MiB chunks, each bound to its
/// position and to whether it is the last, so chunks cannot be reordered,
/// dropped or truncated without detection. Object names are an HMAC rather
/// than the content hash, so the folder does not reveal which known files it
/// holds. File sizes (to the byte) and the number of files are visible.
///
/// `shared/repository.py` reads the same format on a computer.
struct Cipher: @unchecked Sendable {
    static let folderName = "iFetchEncrypted"
    static let magic = Data("IFE1".utf8)
    static let chunk = 1024 * 1024
    /// Nonce (12) plus authentication tag (16), per chunk.
    static let overhead = 28
    static let defaultIterations = 600_000
    static let minimumPassphraseLength = 8
    /// Anything outside this is damage or tampering, not a work factor.
    static let iterationRange = 1...10_000_000

    struct KeyFile: Codable {
        var version = 1
        var kdf = "pbkdf2-hmac-sha256"
        var iterations: Int
        var salt: String
        /// A sealed constant: lets a wrong passphrase be told apart from damage.
        var check: String
    }

    private let dataKey: SymmetricKey
    private let nameKey: SymmetricKey

    init(master: SymmetricKey) {
        dataKey = HKDF<SHA256>.deriveKey(inputKeyMaterial: master, info: Data("ifetch/data".utf8), outputByteCount: 32)
        nameKey = HKDF<SHA256>.deriveKey(inputKeyMaterial: master, info: Data("ifetch/names".utf8), outputByteCount: 32)
    }

    static func master(passphrase: String, salt: Data, iterations: Int) throws -> SymmetricKey {
        // Normalised, so the same passphrase typed on another system matches.
        guard iterationRange.contains(iterations) else { throw BackupError.integrity("key.json") }
        let password = Array(passphrase.precomposedStringWithCanonicalMapping.utf8).map { Int8(bitPattern: $0) }
        var out = [UInt8](repeating: 0, count: 32)
        let status = salt.withUnsafeBytes { saltBytes in
            CCKeyDerivationPBKDF(CCPBKDFAlgorithm(kCCPBKDF2), password, password.count,
                                 saltBytes.bindMemory(to: UInt8.self).baseAddress, salt.count,
                                 CCPseudoRandomAlgorithm(kCCPRFHmacAlgSHA256), UInt32(iterations), &out, out.count)
        }
        guard status == kCCSuccess else { throw BackupError.integrity("key derivation") }
        return SymmetricKey(data: out)
    }

    private static let cacheLock = NSLock()
    private static var cache: [String: Cipher] = [:]

    /// Opens the repository's key with `passphrase`. With `create`, a
    /// repository that has no key yet gets one.
    static func open(repository: URL, passphrase: String, create: Bool, iterations: Int = defaultIterations) throws -> Cipher {
        let fm = FileManager.default
        let url = repository.appendingPathComponent("key.json")
        if let file = try? FileIO.readJSON(KeyFile.self, from: url) {
            guard file.version == 1, file.kdf == "pbkdf2-hmac-sha256", iterationRange.contains(file.iterations),
                  let salt = Data(base64Encoded: file.salt), !salt.isEmpty,
                  let check = Data(base64Encoded: file.check) else { throw BackupError.integrity("key.json") }
            let cacheKey = file.salt + "|" + FileIO.hex(SHA256.hash(data: Data(passphrase.utf8)))
            cacheLock.lock(); let cached = cache[cacheKey]; cacheLock.unlock()
            if let cached { return cached }
            let cipher = Cipher(master: try master(passphrase: passphrase, salt: salt, iterations: file.iterations))
            guard (try? cipher.open(check, purpose: "check")) == Data("ifetch".utf8) else { throw BackupError.wrongPassphrase }
            cacheLock.lock(); cache[cacheKey] = cipher; cacheLock.unlock()
            return cipher
        }
        guard !fm.fileExists(atPath: url.path) else { throw BackupError.integrity("key.json") }
        // Data without its key file must never be given a fresh key: that
        // would make it look like a working backup that can no longer be read.
        let existing = (try? fm.contentsOfDirectory(atPath: repository.appendingPathComponent("objects").path)) ?? []
        guard create, existing.isEmpty else { throw BackupError.notFound("This encrypted backup's key file (key.json)") }
        var salt = Data(count: 16)
        guard salt.withUnsafeMutableBytes({ SecRandomCopyBytes(kSecRandomDefault, 16, $0.baseAddress!) }) == errSecSuccess else {
            throw BackupError.integrity("random")
        }
        let cipher = Cipher(master: try master(passphrase: passphrase, salt: salt, iterations: iterations))
        let file = KeyFile(iterations: iterations, salt: salt.base64EncodedString(),
                           check: try cipher.seal(Data("ifetch".utf8), purpose: "check").base64EncodedString())
        try FileIO.writeJSON(file, to: url, pretty: true)
        return cipher
    }

    // MARK: Names and small blobs

    func name(for sha256: String) -> String {
        HMAC<SHA256>.authenticationCode(for: Data(sha256.utf8), using: nameKey).map { String(format: "%02x", $0) }.joined()
    }

    /// `purpose` is bound into the seal, so a manifest cannot be passed off as a state file or the reverse.
    func seal(_ plain: Data, purpose: String) throws -> Data {
        guard let sealed = try AES.GCM.seal(plain, using: dataKey, authenticating: Data(purpose.utf8)).combined else { throw BackupError.integrity(purpose) }
        return sealed
    }

    func open(_ sealed: Data, purpose: String) throws -> Data {
        try AES.GCM.open(AES.GCM.SealedBox(combined: sealed), using: dataKey, authenticating: Data(purpose.utf8))
    }

    // MARK: Files

    static func sealedSize(_ plain: Int64) -> Int64 {
        let chunks = max(1, (plain + Int64(chunk) - 1) / Int64(chunk))
        return Int64(magic.count) + plain + chunks * Int64(overhead)
    }

    private static func position(_ index: UInt64, final: Bool) -> Data {
        var data = withUnsafeBytes(of: index.bigEndian) { Data($0) }
        data.append(final ? 1 : 0)
        return data
    }

    func encrypt(file source: URL, to target: URL, cancel: CancelToken) throws {
        let total = try FileIO.stat(source).size
        let input = try FileHandle(forReadingFrom: source)
        defer { try? input.close() }
        guard FileManager.default.createFile(atPath: target.path, contents: nil) else {
            throw CocoaError(.fileWriteUnknown, userInfo: [NSFilePathErrorKey: target.path])
        }
        let output = try FileHandle(forWritingTo: target)
        defer { try? output.close() }
        try output.write(contentsOf: Cipher.magic)
        var done: Int64 = 0
        var index: UInt64 = 0
        repeat {
            try cancel.check()
            try autoreleasepool {
                let data = try input.read(upToCount: Cipher.chunk) ?? Data()
                done += Int64(data.count)
                guard !data.isEmpty || total == 0 else { throw BackupError.changedDuringCopy }
                let sealed = try AES.GCM.seal(data, using: dataKey, authenticating: Cipher.position(index, final: done >= total)).combined
                guard let sealed else { throw BackupError.integrity(source.lastPathComponent) }
                try output.write(contentsOf: sealed)
                index += 1
            }
        } while done < total
        try output.synchronize()
    }

    /// Decrypts `source`, hashing the plaintext and optionally writing it to `copy`.
    func decrypt(file source: URL, copyTo copy: URL? = nil, cancel: CancelToken,
                 onBytes: (Int64) -> Void = { _ in }) throws -> (sha256: String, bytes: Int64) {
        let size = try FileIO.stat(source).size
        let input = try FileHandle(forReadingFrom: source)
        defer { try? input.close() }
        guard try input.read(upToCount: Cipher.magic.count) == Cipher.magic else { throw BackupError.integrity(source.lastPathComponent) }
        var output: FileHandle?
        if let copy {
            guard FileManager.default.createFile(atPath: copy.path, contents: nil) else {
                throw CocoaError(.fileWriteUnknown, userInfo: [NSFilePathErrorKey: copy.path])
            }
            output = try FileHandle(forWritingTo: copy)
        }
        defer { try? output?.close() }
        var remaining = size - Int64(Cipher.magic.count)
        guard remaining >= Int64(Cipher.overhead) else { throw BackupError.integrity(source.lastPathComponent) }
        var sha = SHA256()
        var total: Int64 = 0
        var index: UInt64 = 0
        while remaining > 0 {
            try cancel.check()
            try autoreleasepool {
                let length = Int(min(Int64(Cipher.chunk + Cipher.overhead), remaining))
                guard length >= Cipher.overhead, let block = try input.read(upToCount: length), block.count == length else {
                    throw BackupError.integrity(source.lastPathComponent)
                }
                remaining -= Int64(length)
                let plain: Data
                do {
                    plain = try AES.GCM.open(AES.GCM.SealedBox(combined: block), using: dataKey,
                                             authenticating: Cipher.position(index, final: remaining == 0))
                } catch { throw BackupError.integrity(source.lastPathComponent) }
                sha.update(data: plain)
                try output?.write(contentsOf: plain)
                total += Int64(plain.count)
                onBytes(Int64(plain.count))
                index += 1
            }
        }
        try output?.synchronize()
        return (FileIO.hex(sha.finalize()), total)
    }
}
