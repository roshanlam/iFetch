"""Portable iFetch v1 repository tools. Python 3.10+, no dependencies
(an encrypted repository additionally needs the ``cryptography`` package).

Reads and writes the same ``iFetchRepository`` folder the iOS app produces in
"Snapshots" mode, so a backup made on a phone can be listed, verified, restored
and pruned on any computer:

    iFetchRepository/
      objects/<lowercase SHA-256>     raw file bytes, stored once per content
      snapshots/<UUID>.json           one manifest per snapshot
      state/, tmp/                    the app's bookkeeping; ignored here

A manifest has ``version`` (1), ``id``, ``createdAt`` (ISO 8601), ``source``,
``directories`` (relative paths) and ``files`` (``path``, ``sha256``,
``bytes``). ``partial: true`` marks a snapshot in which some files could not be
read. ``origin``, when present, identifies the backup plan that wrote the
snapshot; the app's automatic clean-up only removes snapshots carrying its own.
Unknown keys are ignored so newer writers stay readable. Several devices may
write to one repository at once: each uses its own folder under ``tmp/``.

An encrypted repository is a folder named ``iFetchEncrypted`` with a
``key.json`` beside ``objects``. The passphrase is asked for, or read from
``IFETCH_PASSPHRASE``. There, objects are named by an HMAC of their SHA-256,
manifests are ``<UUID>.json.enc``, and every file is AES-256-GCM in 1 MiB
chunks; see ``Cipher`` below for the exact layout.
"""
import argparse
import base64
import getpass
import hashlib
import hmac
import json
import os
import shutil
import sys
import tempfile
import unicodedata
import uuid
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath

#: System clutter the iOS app also leaves out.
SKIPPED_NAMES = frozenset({
    '.DS_Store', '.Trash', '.Trashes', '.TemporaryItems', '.Spotlight-V100',
    '.fseventsd', '.DocumentRevisions-V100', '.ifetch', '_iFetch Previous Versions',
})


def digest(path):
    h = hashlib.sha256()
    n = 0
    with path.open('rb') as f:
        while block := f.read(1024 * 1024):
            h.update(block)
            n += len(block)
    return h.hexdigest(), n


def safe(base, name):
    """Join a manifest path onto ``base``, refusing anything that could leave it."""
    # A backslash is an ordinary character in a file name on macOS, iOS and
    # Linux, and the app backs such files up. It only separates folders on
    # Windows, where it is refused.
    if not name or '\0' in name or any(part in ('', '.', '..') for part in name.split('/')):
        raise ValueError('Unsafe path: ' + repr(name))
    if os.sep == '\\' and '\\' in name:
        raise ValueError('This file name cannot be stored on Windows: ' + repr(name))
    path = base.joinpath(*PurePosixPath(name).parts)
    if not path.resolve().is_relative_to(base.resolve()):
        raise ValueError('Path escapes its folder: ' + repr(name))
    return path


class Cipher:
    """The key of an encrypted repository.

    ``key.json`` holds ``salt`` and ``iterations`` for PBKDF2-HMAC-SHA256 over
    the NFC-normalised passphrase, giving a 32-byte master key. HKDF-SHA256
    (no salt) derives two keys from it: info ``ifetch/data`` for AES-256-GCM
    and info ``ifetch/names`` for object names.

    A sealed blob is ``nonce(12) || ciphertext || tag(16)``. Manifests and
    ``key.json``'s ``check`` value are single blobs whose associated data is
    their purpose (``manifest``, ``check``). An object file is ``IFE1``
    followed by one blob per 1 MiB of plaintext; each blob's associated data
    is its index (8 bytes, big-endian) and one byte that is 1 for the final
    chunk, so chunks cannot be reordered, dropped or cut off unnoticed.
    """

    MAGIC = b'IFE1'
    CHUNK = 1024 * 1024
    OVERHEAD = 28

    def __init__(self, master):
        try:
            from cryptography.hazmat.primitives import hashes
            from cryptography.hazmat.primitives.ciphers.aead import AESGCM
            from cryptography.hazmat.primitives.kdf.hkdf import HKDF
        except ImportError:
            raise ValueError('This repository is encrypted. Reading it needs one extra package: '
                             'pip install cryptography') from None

        def derive(info):
            return HKDF(algorithm=hashes.SHA256(), length=32, salt=None, info=info).derive(master)

        self._aead = AESGCM(derive(b'ifetch/data'))
        self._names = derive(b'ifetch/names')

    @staticmethod
    def _master(passphrase, salt, iterations):
        text = unicodedata.normalize('NFC', passphrase).encode('utf-8')
        return hashlib.pbkdf2_hmac('sha256', text, salt, iterations, 32)

    @classmethod
    def open_repository(cls, root, passphrase):
        key = json.loads((root / 'key.json').read_text(encoding='utf-8'))
        if key.get('version') != 1 or key.get('kdf') != 'pbkdf2-hmac-sha256':
            raise ValueError('key.json: unsupported key format')
        iterations = key.get('iterations')
        if not isinstance(iterations, int) or isinstance(iterations, bool) or not 1 <= iterations <= 10_000_000:
            raise ValueError('key.json: damaged (work factor out of range)')
        cipher = cls(cls._master(passphrase, base64.b64decode(key['salt']), iterations))
        try:
            good = cipher.open(base64.b64decode(key['check']), 'check') == b'ifetch'
        except ValueError:
            good = False
        if not good:
            raise ValueError('Wrong passphrase')
        return cipher

    @classmethod
    def create_repository(cls, root, passphrase, iterations=600_000):
        if (root / 'key.json').exists():
            return cls.open_repository(root, passphrase)
        if (root / 'objects').is_dir() and any((root / 'objects').iterdir()):
            raise ValueError('This repository already holds data and has no key.json; refusing to give it a new key')
        salt = os.urandom(16)
        cipher = cls(cls._master(passphrase, salt, iterations))
        root.mkdir(parents=True, exist_ok=True)
        (root / 'key.json').write_text(json.dumps(dict(
            version=1, kdf='pbkdf2-hmac-sha256', iterations=iterations,
            salt=base64.b64encode(salt).decode(), check=base64.b64encode(cipher.seal(b'ifetch', 'check')).decode(),
        ), indent=2), encoding='utf-8')
        return cipher

    def name(self, sha256):
        return hmac.new(self._names, sha256.encode(), 'sha256').hexdigest()

    def seal(self, plain, purpose, associated=None):
        nonce = os.urandom(12)
        return nonce + self._aead.encrypt(nonce, plain, purpose.encode() if associated is None else associated)

    def open(self, sealed, purpose, associated=None):
        from cryptography.exceptions import InvalidTag
        try:
            return self._aead.decrypt(sealed[:12], sealed[12:], purpose.encode() if associated is None else associated)
        except (InvalidTag, ValueError):
            raise ValueError(f'Damaged or not written with this key ({purpose})') from None

    def sealed_size(self, plain):
        return len(self.MAGIC) + plain + max(1, -(-plain // self.CHUNK)) * self.OVERHEAD

    def encrypt_file(self, source, target):
        total = source.stat().st_size
        done = index = 0
        with source.open('rb') as fin, target.open('wb') as fout:
            fout.write(self.MAGIC)
            while True:
                block = fin.read(self.CHUNK)
                done += len(block)
                final = done >= total
                fout.write(self.seal(block, 'object', index.to_bytes(8, 'big') + bytes([final])))
                index += 1
                if final:
                    break

    def decrypt_file(self, path):
        """Yield the plaintext of an object file, chunk by chunk."""
        remaining = path.stat().st_size - len(self.MAGIC)
        with path.open('rb') as f:
            if f.read(len(self.MAGIC)) != self.MAGIC or remaining < self.OVERHEAD:
                raise ValueError('Not an encrypted object: ' + path.name)
            index = 0
            while remaining > 0:
                block = f.read(min(self.CHUNK + self.OVERHEAD, remaining))
                remaining -= len(block)
                if len(block) < self.OVERHEAD:
                    raise ValueError('Truncated object: ' + path.name)
                yield self.open(block, 'object', index.to_bytes(8, 'big') + bytes([remaining == 0]))
                index += 1


def object_path(root, sha256, cipher=None):
    if len(sha256) != 64 or any(c not in '0123456789abcdef' for c in sha256):
        raise ValueError('Invalid hash: ' + repr(sha256))
    return root / 'objects' / (cipher.name(sha256) if cipher else sha256)


def read_object(root, sha256, cipher=None, copy_to=None):
    """Hash a stored object's original bytes, optionally writing them out."""
    path = object_path(root, sha256, cipher)
    if cipher is None:
        if copy_to is not None:
            shutil.copyfile(path, copy_to)
        return digest(path)
    h = hashlib.sha256()
    n = 0
    out = copy_to.open('wb') if copy_to is not None else None
    try:
        for block in cipher.decrypt_file(path):
            h.update(block)
            n += len(block)
            if out:
                out.write(block)
    finally:
        if out:
            out.close()
    return h.hexdigest(), n


def manifests(root, cipher=None):
    """Yield ``(path, manifest)`` for every snapshot, oldest file name first."""
    suffix = '.json.enc' if cipher else '.json'
    for path in sorted((root / 'snapshots').glob('*' + suffix)):
        raw = path.read_bytes()
        manifest = json.loads(cipher.open(raw, 'manifest') if cipher else raw)
        if manifest.get('version') != 1:
            raise ValueError(f'{path.name}: unsupported manifest version {manifest.get("version")!r}')
        if str(uuid.UUID(manifest['id'])).lower() != path.name[:-len(suffix)].lower():
            raise ValueError(f'{path.name}: manifest ID does not match its file name')
        yield path, manifest


def verify(root, manifest, cipher=None):
    """Raise if any object a snapshot needs is missing or has changed."""
    checked = {}
    for entry in manifest['files']:
        safe(root, entry['path'])
        key = entry['sha256']
        if key not in checked:
            try:
                checked[key] = read_object(root, key, cipher) == (key, entry['bytes'])
            except (OSError, ValueError):
                checked[key] = False
        if not checked[key]:
            raise ValueError('Missing or damaged object for: ' + entry['path'])
    for directory in manifest['directories']:
        safe(root, directory)


def backup(root, source, warn=lambda message: print(message, file=sys.stderr), cipher=None):
    root = root.resolve()
    source = source.resolve()
    if root == source or root.is_relative_to(source) or source.is_relative_to(root):
        raise ValueError('The repository and the source folder overlap')
    if not source.is_dir():
        raise ValueError('Source must be a folder')
    for name in ('objects', 'snapshots'):
        (root / name).mkdir(parents=True, exist_ok=True)

    files, directories, skipped = [], [], 0
    unlisted = []

    def could_not_list(error):
        # Without this os.walk passes over an unreadable folder in silence and
        # the snapshot would claim to be complete.
        unlisted.append(error)
        warn(f'Skipped (folder could not be read): {getattr(error, "filename", error)}')

    def storable(text):
        try:
            text.encode('utf-8')
            return True
        except UnicodeEncodeError:
            return False

    for current, subdirs, names in os.walk(source, onerror=could_not_list):
        subdirs[:] = sorted(d for d in subdirs if d not in SKIPPED_NAMES)
        here = Path(current)
        for name in list(subdirs):
            if not storable(name):
                subdirs.remove(name)
                warn(f'Skipped (name is not valid text): {name!r}')
                skipped += 1
            elif (here / name).is_symlink():
                subdirs.remove(name)
                warn(f'Skipped link: {(here / name).relative_to(source).as_posix()}')
                skipped += 1
            else:
                directories.append((here / name).relative_to(source).as_posix())
        for name in sorted(names):
            if name in SKIPPED_NAMES:
                continue
            if not storable(name):
                warn(f'Skipped (name is not valid text): {name!r}')
                skipped += 1
                continue
            path = here / name
            relative = path.relative_to(source).as_posix()
            if path.is_symlink() or not path.is_file():
                warn(f'Skipped (not a regular file): {relative}')
                skipped += 1
                continue
            fd, temporary = tempfile.mkstemp(dir=root / 'objects', suffix='.partial')
            os.close(fd)
            temporary = Path(temporary)
            try:
                shutil.copyfile(path, temporary)
                sha256, size = digest(temporary)
                target = object_path(root, sha256, cipher)
                stored = cipher.sealed_size(size) if cipher else size
                if not (target.is_file() and target.stat().st_size == stored):
                    if cipher:
                        sealed = temporary.with_suffix('.sealed.partial')
                        try:
                            cipher.encrypt_file(temporary, sealed)
                            os.replace(sealed, target)
                        finally:
                            sealed.unlink(missing_ok=True)
                    else:
                        os.replace(temporary, target)
                files.append(dict(path=relative, sha256=sha256, bytes=size))
            except OSError as exc:
                warn(f'Skipped (could not be read): {relative}: {exc}')
                skipped += 1
            finally:
                temporary.unlink(missing_ok=True)

    ident = str(uuid.uuid4())
    manifest = dict(version=1, id=ident, createdAt=datetime.now(timezone.utc).isoformat(), source=source.name,
                    files=sorted(files, key=lambda e: e['path']), directories=sorted(directories))
    if skipped or unlisted:
        manifest['partial'] = True
    target = root / 'snapshots' / (f'{ident}.json.enc' if cipher else f'{ident}.json')
    temporary = target.with_suffix('.partial')
    if cipher:
        temporary.write_bytes(cipher.seal(json.dumps(manifest).encode('utf-8'), 'manifest'))
    else:
        temporary.write_text(json.dumps(manifest, indent=2), encoding='utf-8')
    os.replace(temporary, target)
    return ident


def restore(root, manifest, output, cipher=None):
    verify(root, manifest, cipher)
    output.mkdir(parents=True, exist_ok=False)
    for directory in manifest['directories']:
        safe(output, directory).mkdir(parents=True, exist_ok=True)
    for entry in manifest['files']:
        target = safe(output, entry['path'])
        target.parent.mkdir(parents=True, exist_ok=True)
        read_object(root, entry['sha256'], cipher, copy_to=target)


def prune(root, path, manifest, others, apply, cipher=None):
    live = {e['sha256'] for other in others for e in other['files']}
    dead = {e['sha256'] for e in manifest['files']} - live
    stored = [object_path(root, h, cipher) for h in dead]
    reclaimable = sum(p.stat().st_size for p in stored if p.is_file())
    if apply:
        # Manifest first: a crash here leaves unreferenced data, never a
        # snapshot that points at data which is gone.
        path.unlink()
        for p in stored:
            p.unlink(missing_ok=True)
    return {'snapshot': manifest['id'], 'reclaimable_bytes': reclaimable, 'applied': apply}


def usage(root, all_manifests):
    objects = [p for p in (root / 'objects').glob('*') if p.is_file() and not p.name.endswith('.partial')]
    return {'snapshots': len(all_manifests), 'object_bytes': sum(p.stat().st_size for p in objects),
            'logical_bytes': sum(e['bytes'] for m in all_manifests for e in m['files'])}


def run(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument('root', type=Path, help='the iFetchRepository folder')
    parser.add_argument('command', choices=['backup', 'list', 'verify', 'restore', 'usage', 'prune'])
    parser.add_argument('--source', type=Path, help='folder to back up (backup)')
    parser.add_argument('--id', help='snapshot ID (verify, restore, prune)')
    parser.add_argument('--output', type=Path, help='new folder to restore into (restore)')
    parser.add_argument('--apply', action='store_true', help='actually delete (prune); without it prune only reports')
    parser.add_argument('--encrypt', action='store_true',
                        help='backup: make a new repository an encrypted one (existing ones are detected)')
    args = parser.parse_args(argv)
    root = args.root

    cipher = None
    if (root / 'key.json').is_file() or (args.command == 'backup' and args.encrypt):
        passphrase = os.environ.get('IFETCH_PASSPHRASE') or getpass.getpass('Passphrase: ')
        if args.command == 'backup':
            cipher = Cipher.create_repository(root, passphrase)
        else:
            cipher = Cipher.open_repository(root, passphrase)

    if args.command == 'backup':
        if args.source is None:
            raise ValueError('backup needs --source')
        print(backup(root, args.source, cipher=cipher))
        return
    if not (root / 'snapshots').is_dir():
        raise ValueError(f'{root} is not an iFetch repository (no snapshots folder)')
    found = list(manifests(root, cipher))
    everything = [m for _, m in found]
    selected = [(p, m) for p, m in found if m['id'].lower() == (args.id or '').lower()]
    if args.id and not selected:
        raise ValueError('Snapshot not found: ' + args.id)

    if args.command == 'list':
        print(json.dumps(everything, indent=2))
    elif args.command == 'usage':
        print(json.dumps(usage(root, everything)))
    elif args.command == 'verify':
        for _, manifest in (selected if args.id else found):
            verify(root, manifest, cipher)
        print('Verified')
    else:
        if len(selected) != 1:
            raise ValueError(f'{args.command} needs --id with one existing snapshot ID')
        path, manifest = selected[0]
        if args.command == 'restore':
            if args.output is None:
                raise ValueError('restore needs --output')
            restore(root, manifest, args.output, cipher)
            print(f'Restored {len(manifest["files"])} files to {args.output}')
        else:
            # Every manifest was parsed above (an unreadable one stops the
            # command before this point), which is what makes deleting safe.
            # Object contents are deliberately not checked here: a damaged
            # snapshot is exactly the one a person needs to be able to remove.
            print(json.dumps(prune(root, path, manifest, [m for p, m in found if p != path], args.apply, cipher)))


def main(argv=None):
    try:
        run(argv)
    except (ValueError, OSError, KeyError) as exc:
        print(f'Error: {exc}', file=sys.stderr)
        return 2
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
