"""Run with: python -m pytest shared/test_repository.py"""
import json
import os
from pathlib import Path

import pytest

import repository as repo


@pytest.fixture
def tree(tmp_path):
    source = tmp_path / 'Documents'
    (source / 'dir').mkdir(parents=True)
    (source / 'empty').mkdir()
    (source / 'a.txt').write_text('alpha')
    (source / 'dir' / 'b.txt').write_text('beta')
    (source / 'dir' / 'dup.txt').write_text('alpha')
    (source / '.DS_Store').write_text('clutter')
    return tmp_path / 'iFetchRepository', source


def only(root):
    return [m for _, m in repo.manifests(root)][0]


def test_backup_deduplicates_and_skips_clutter(tree):
    root, source = tree
    repo.backup(root, source)
    manifest = only(root)
    assert [e['path'] for e in manifest['files']] == ['a.txt', 'dir/b.txt', 'dir/dup.txt']
    assert manifest['directories'] == ['dir', 'empty']
    assert len(list((root / 'objects').iterdir())) == 2
    assert 'partial' not in manifest


def test_restore_round_trip(tree, tmp_path):
    root, source = tree
    repo.backup(root, source)
    out = tmp_path / 'out'
    repo.restore(root, only(root), out)
    assert (out / 'dir' / 'dup.txt').read_text() == 'alpha'
    assert (out / 'empty').is_dir()
    with pytest.raises(FileExistsError):
        repo.restore(root, only(root), out)


def test_verify_detects_damage(tree):
    root, source = tree
    repo.backup(root, source)
    manifest = only(root)
    repo.verify(root, manifest)
    victim = root / 'objects' / manifest['files'][0]['sha256']
    victim.write_text('alphX')
    with pytest.raises(ValueError):
        repo.verify(root, manifest)


def test_links_are_skipped_and_snapshot_marked_partial(tree):
    root, source = tree
    os.symlink(source / 'a.txt', source / 'link.txt')
    warnings = []
    repo.backup(root, source, warn=warnings.append)
    manifest = only(root)
    assert manifest['partial'] is True
    assert 'link.txt' not in [e['path'] for e in manifest['files']]
    assert any('link.txt' in w for w in warnings)


def test_prune_keeps_objects_other_snapshots_need(tree):
    root, source = tree
    repo.backup(root, source)
    (source / 'a.txt').unlink()
    (source / 'dir' / 'dup.txt').unlink()
    (source / 'new.txt').write_text('new')
    repo.backup(root, source)
    found = sorted(repo.manifests(root), key=lambda pm: len(pm[1]['files']), reverse=True)
    (old_path, old), (_, new) = found
    dry = repo.prune(root, old_path, old, [new], apply=False)
    assert dry == {'snapshot': old['id'], 'reclaimable_bytes': 5, 'applied': False}
    assert old_path.exists()
    repo.prune(root, old_path, old, [new], apply=True)
    assert not old_path.exists()
    repo.verify(root, new)


@pytest.mark.parametrize('bad', ['../x', '/abs', 'a/../../b', 'a//b', '', 'a\0b'])
def test_hostile_manifest_paths_are_refused(tmp_path, bad):
    with pytest.raises(ValueError):
        repo.safe(tmp_path, bad)


def test_app_bookkeeping_folders_and_extra_keys_are_tolerated(tree):
    root, source = tree
    ident = repo.backup(root, source)
    (root / 'state').mkdir()
    (root / 'state' / 'Documents.json').write_text('{}')
    path = root / 'snapshots' / f'{ident}.json'
    manifest = json.loads(path.read_text())
    manifest['futureField'] = 1
    path.write_text(json.dumps(manifest))
    assert repo.main([str(root), 'verify']) == 0
    assert repo.usage(root, [only(root)])['object_bytes'] == 9


def test_cli_reports_mistakes_without_a_traceback(tree, capsys):
    root, source = tree
    assert repo.main([str(root), 'backup']) == 2
    assert repo.main([str(root), 'list']) == 2
    repo.backup(root, source)
    assert repo.main([str(root), 'restore', '--id', 'nope', '--output', str(root.parent / 'o')]) == 2
    assert 'Error:' in capsys.readouterr().err


# -- found in review ----------------------------------------------------------

@pytest.mark.skipif(os.name == 'nt' or os.geteuid() == 0, reason='needs POSIX permissions and a non-root user')
def test_a_folder_that_cannot_be_listed_marks_the_snapshot_partial(tmp_path):
    source = tmp_path / 'src'
    (source / 'locked').mkdir(parents=True)
    (source / 'locked' / 'inside.txt').write_text('hidden')
    (source / 'a.txt').write_text('a')
    (source / 'locked').chmod(0)
    warnings = []
    try:
        repo.backup(tmp_path / 'repo', source, warn=warnings.append)
    finally:
        (source / 'locked').chmod(0o755)
    (_, manifest), = repo.manifests(tmp_path / 'repo')
    assert manifest.get('partial') is True
    assert any('could not be read' in w for w in warnings)


def test_a_damaged_snapshot_can_still_be_pruned(tmp_path):
    source = tmp_path / 'src'
    source.mkdir()
    (source / 'a.txt').write_text('one')
    root = tmp_path / 'repo'
    broken = repo.backup(root, source)
    (source / 'a.txt').write_text('two')
    repo.backup(root, source)
    for entry in next(m for _, m in repo.manifests(root) if m['id'] == broken)['files']:
        repo.object_path(root, entry['sha256']).unlink()

    assert repo.main([str(root), 'prune', '--id', broken, '--apply']) == 0
    assert [m['id'] for _, m in repo.manifests(root)] != [] and broken not in [m['id'] for _, m in repo.manifests(root)]
    assert repo.main([str(root), 'verify']) == 0


@pytest.mark.skipif(os.name == 'nt', reason='a backslash separates folders on Windows')
def test_a_backslash_in_a_file_name_is_an_ordinary_character(tmp_path):
    source = tmp_path / 'src'
    source.mkdir()
    (source / 'notes\\draft.txt').write_text('x')
    root = tmp_path / 'repo'
    repo.backup(root, source)
    (_, manifest), = repo.manifests(root)
    repo.verify(root, manifest)
    repo.restore(root, manifest, tmp_path / 'out')
    assert (tmp_path / 'out' / 'notes\\draft.txt').read_text() == 'x'
    assert [p.name for p in (tmp_path / 'out').iterdir()] == ['notes\\draft.txt']


# -- encrypted repositories ---------------------------------------------------

pytest.importorskip('cryptography')


@pytest.fixture
def sealed(tmp_path):
    source = tmp_path / 'Documents'
    (source / 'dir').mkdir(parents=True)
    (source / 'a.txt').write_text('alpha')
    (source / 'dir' / 'secret plans.txt').write_text('beta')
    (source / 'dir' / 'dup.txt').write_text('alpha')
    (source / 'empty.bin').write_bytes(b'')
    (source / 'big.bin').write_bytes(bytes(range(256)) * 4096 * 2 + b'tail')   # just over two chunks
    (source / 'exact.bin').write_bytes(b'x' * repo.Cipher.CHUNK)               # exactly one chunk
    root = tmp_path / 'iFetchEncrypted'
    cipher = repo.Cipher.create_repository(root, 'correct horse', iterations=1000)
    repo.backup(root, source, cipher=cipher)
    return root, source, cipher


def test_encrypted_round_trip_restores_identical_files(sealed, tmp_path):
    root, source, _ = sealed
    cipher = repo.Cipher.open_repository(root, 'correct horse')
    (_, manifest), = repo.manifests(root, cipher)
    repo.restore(root, manifest, tmp_path / 'out', cipher)
    for path in source.rglob('*'):
        if path.is_file():
            assert (tmp_path / 'out' / path.relative_to(source)).read_bytes() == path.read_bytes()


def test_nothing_readable_is_left_at_the_destination(sealed):
    root, source, _ = sealed
    everything = b''.join(p.read_bytes() for p in root.rglob('*') if p.is_file())
    names = ' '.join(p.name for p in root.rglob('*'))
    assert b'secret plans' not in everything and b'alpha' not in everything
    assert 'secret' not in names
    plain_hash = repo.digest(source / 'a.txt')[0]
    assert plain_hash not in names, 'object names must not be the content hash'
    assert len(list((root / 'objects').iterdir())) == 5, 'identical files are still stored once'


def test_wrong_passphrase_is_refused(sealed):
    root, _, _ = sealed
    with pytest.raises(ValueError, match='Wrong passphrase'):
        repo.Cipher.open_repository(root, 'incorrect horse')


def test_tampering_truncation_and_swapped_objects_are_detected(sealed):
    root, source, cipher = sealed
    (_, manifest), = repo.manifests(root, cipher)
    big = repo.object_path(root, repo.digest(source / 'big.bin')[0], cipher)
    original = big.read_bytes()

    flipped = bytearray(original)
    flipped[len(flipped) // 2] ^= 1
    big.write_bytes(bytes(flipped))
    with pytest.raises(ValueError):
        repo.verify(root, manifest, cipher)

    big.write_bytes(original[:4 + repo.Cipher.CHUNK + repo.Cipher.OVERHEAD])   # cut at a chunk boundary
    with pytest.raises(ValueError):
        repo.verify(root, manifest, cipher)

    chunk = repo.Cipher.CHUNK + repo.Cipher.OVERHEAD
    big.write_bytes(original[:4] + original[4 + chunk:4 + 2 * chunk] + original[4:4 + chunk] + original[4 + 2 * chunk:])
    with pytest.raises(ValueError):
        repo.verify(root, manifest, cipher)

    big.write_bytes(original)
    repo.verify(root, manifest, cipher)


def test_data_without_its_key_file_is_never_given_a_new_key(sealed):
    root, _, _ = sealed
    (root / 'key.json').unlink()
    with pytest.raises(ValueError, match='refusing'):
        repo.Cipher.create_repository(root, 'correct horse')


def test_cli_reads_an_encrypted_repository_with_the_passphrase_from_the_environment(sealed, tmp_path, capsys, monkeypatch):
    root, _, _ = sealed
    monkeypatch.setenv('IFETCH_PASSPHRASE', 'correct horse')
    assert repo.main([str(root), 'verify']) == 0
    assert 'Verified' in capsys.readouterr().out
    monkeypatch.setenv('IFETCH_PASSPHRASE', 'nope')
    assert repo.main([str(root), 'verify']) == 2
    assert 'Wrong passphrase' in capsys.readouterr().err


# -- found in review ----------------------------------------------------------

def test_key_file_with_an_absurd_work_factor_is_refused_not_obeyed(sealed):
    root, _, _ = sealed
    key = json.loads((root / 'key.json').read_text())
    for bad in (-1, 0, 4_000_000_000, '1000', True):
        key['iterations'] = bad
        (root / 'key.json').write_text(json.dumps(key))
        with pytest.raises(ValueError, match='work factor'):
            repo.Cipher.open_repository(root, 'correct horse')
