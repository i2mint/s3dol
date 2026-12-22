"""A local folder to a store and back: push, verify and pull a tree by its manifest.

A *manifest* is a plain, JSON-able ``dict`` that says what the tree holds:
``{"version": 1, "files": {path: {"size", "sha256"}}, "links": {path: target}, "dirs": [path]}``
(``dirs`` are the empty folders; an executable file has ``"executable": True``; other
modes, owners and times are not kept). It is what makes the round trip checkable, and it
carries what an object store cannot hold, above all symbolic links (a Hugging Face cache
is mostly links). Where the manifest is kept is the caller's choice (``s3dol.S3Jsons`` is
a store for it). Extra top-level keys are ignored.

>>> import tempfile, pathlib
>>> from s3dol.testing import mock_s3
>>> root = pathlib.Path(tempfile.mkdtemp())
>>> _ = (root / "a").mkdir(), (root / "a" / "x.bin").write_bytes(b"data")
>>> (root / "latest").symlink_to("a/x.bin")
>>> manifest = tree_manifest(root)
>>> manifest["links"]
{'latest': 'a/x.bin'}
>>> store = mock_s3()
>>> push_tree(store, root, manifest)
['a/x.bin']
>>> push_tree(store, root, manifest)  # resumable: what is there is not sent again
[]
>>> verify_tree(store, manifest)  # downloads and hashes; {} means every byte matched
{}
>>> back = pathlib.Path(tempfile.mkdtemp())
>>> pull_tree(store, back, manifest, only=["latest"])  # a link brings its target
['a/x.bin', 'latest']
>>> (back / "latest").read_bytes()
b'data'

What ``verify_tree`` finds wrong is sent again with ``push_tree(..., keys=problems)``.
Nothing here deletes anything, locally or in the store, and ``pull_tree`` replaces a local
file that differs only when asked to (``differing="replace"``).
"""

from __future__ import annotations

import hashlib
import os
import shutil
import stat
import time
import uuid
from collections.abc import Callable, Iterable, Iterator, Mapping
from concurrent.futures import FIRST_EXCEPTION, ThreadPoolExecutor, wait
from fnmatch import fnmatch
from pathlib import Path, PurePosixPath
from typing import Optional

from s3dol.values import Filepath

MANIFEST_VERSION = 1
#: Files moved at the same time.
DFLT_MAX_WORKERS = 8
#: Reads of one part of an object before its error is final (waits 1, 2, 4... s between).
DFLT_ATTEMPTS = 4
#: What :func:`pull_tree` may do with a local file that is not the manifest's.
DIFFERING = ("raise", "keep", "replace")
#: A file from this size on is uploaded alone: boto3 sends it in parallel parts
#: (its default ``multipart_threshold``).
_LARGE_BYTES = 8 * 2**20
#: Objects are read in ranges of this size, so a cut connection costs one range.
_RANGE_BYTES = 16 * 2**20
#: What a download is called until it is complete; a killed one leaves it behind.
_PART = ".s3dol-{}.part"


def _silent(message: str) -> None:
    """The default ``log``."""


def tree_manifest(
    root,
    *,
    exclude: Iterable[str] = (),
    sha256_of: Optional[Callable[[Path], str]] = None,
    max_workers: int = DFLT_MAX_WORKERS,
) -> dict:
    """The files (size, sha256), symbolic links and empty folders of the folder ``root``.

    Args:
        root: The folder.
        exclude: ``fnmatch`` patterns of relative paths to leave out (``*`` also
            matches ``/``): ``"*/.cache/*"``.
        sha256_of: How to hash a file (default: read it); pass a lookup to reuse
            digests already computed.
        max_workers: Files hashed at the same time.

    What a killed :func:`pull_tree` left unfinished (``.s3dol-*.part``) is left out.

    Raises:
        ValueError: for what could not be restored, which would be a silent loss: a
            link that is broken or points outside ``root`` or at something excluded,
            a socket, pipe or device.
    """
    root = Path(root)
    if not root.is_dir():
        raise NotADirectoryError(str(root))
    exclude = [*_as_list(exclude), _PART.format("*"), "*/" + _PART.format("*")]
    files, links, dirs = [], {}, []
    for folder, dirnames, filenames in os.walk(root, onerror=_raise):
        if not dirnames and not filenames and Path(folder) != root:
            rel = Path(folder).relative_to(root).as_posix()
            if not _matches(rel, exclude):
                dirs.append(rel)
        for name in dirnames + filenames:
            path = Path(folder, name)
            rel = path.relative_to(root).as_posix()
            if _matches(rel, exclude):
                continue
            if path.is_symlink():
                links[rel] = _link_target(path, root)
            elif path.is_file():
                files.append(rel)
            elif not path.is_dir():
                raise ValueError(f"{rel!r} is not a file, a folder or a link")
    with ThreadPoolExecutor(max_workers) as pool:
        digests = pool.map(sha256_of or _sha256_of_file, (root / f for f in files))
        entries = {rel: _entry(root / rel, sha) for rel, sha in zip(files, digests)}
    manifest = {
        "version": MANIFEST_VERSION,
        "files": dict(sorted(entries.items())),
        "links": dict(sorted(links.items())),
        "dirs": sorted(dirs),
    }
    for rel in _paths(manifest):
        _inside(root, rel)
    for rel, target in manifest["links"].items():
        if not _at_or_under(manifest, target):
            raise ValueError(f"The link {rel!r} points at {target!r}, not in the tree")
    return manifest


def push_tree(
    store,
    root,
    manifest: Mapping,
    *,
    previous: Optional[Mapping] = None,
    keys: Optional[Iterable[str]] = None,
    max_workers: int = DFLT_MAX_WORKERS,
    log: Callable[[str], object] = _silent,
) -> list[str]:
    """Upload the manifest's files that ``store`` does not have; return their keys.

    A file is skipped when the store holds an object of its size, unless
    ``previous`` (the manifest of the last push) gives it another sha256. An equal
    size proves nothing about the content, so call :func:`verify_tree` afterwards, and
    give what it found to ``keys``: those files are sent whatever the store holds.
    """
    from s3dol.capabilities import listed_info

    files = manifest["files"]
    if keys is not None:
        todo = _as_list(keys)
    else:
        before = (previous or {}).get("files", {})
        there = {key: info.size for key, info in listed_info(store).items()}

        def is_there(rel) -> bool:
            same = before.get(rel, files[rel])["sha256"] == files[rel]["sha256"]
            return same and there.get(rel) == files[rel]["size"]

        todo = [rel for rel in files if not is_there(rel)]

    def push(rel):
        store[rel] = Filepath(str(_inside(root, rel)))
        log(f"pushed {rel} ({files[rel]['size']} bytes)")

    # Parallel files, or parallel parts of one file: both at once would hold a
    # gigabyte in memory and ask for more connections than the client keeps.
    small = [rel for rel in todo if files[rel]["size"] < _LARGE_BYTES]
    _for_each(push, small, max_workers=max_workers)
    for rel in todo:
        if files[rel]["size"] >= _LARGE_BYTES:
            push(rel)
    return todo


def verify_tree(
    store,
    manifest: Mapping,
    *,
    keys: Optional[Iterable[str]] = None,
    max_workers: int = DFLT_MAX_WORKERS,
    attempts: int = DFLT_ATTEMPTS,
    log: Callable[[str], object] = _silent,
) -> dict[str, str]:
    """Read every file back from ``store`` and compare its sha256: ``{key: problem}``.

    Nothing is written to disk. ``keys`` limits the check, for instance to the ones just
    pushed again. A read that keeps failing is that key's problem, not an exception.
    """
    from s3dol.capabilities import handles, listed_info

    files = manifest["files"]
    objects = handles(store)
    there = {key: info.size for key, info in listed_info(store).items()}

    def problem(rel):
        size = files[rel]["size"]
        if rel not in there:
            return "missing"
        if there[rel] != size:
            return f"{there[rel]} bytes, not {size}"
        digest = hashlib.sha256()
        try:
            for chunk in _read(objects[rel], size, attempts=attempts):
                digest.update(chunk)
        except Exception as error:
            return f"could not be read: {type(error).__name__}: {error}"
        return None if digest.hexdigest() == files[rel]["sha256"] else "sha256 differs"

    def check(rel):
        found = problem(rel)
        log(f"PROBLEM {rel}: {found}" if found else f"verified {rel}")
        return found

    keys = list(files) if keys is None else _as_list(keys)
    results = _for_each(check, keys, max_workers=max_workers)
    return {rel: found for rel, found in zip(keys, results) if found}


def pull_tree(
    store,
    root,
    manifest: Mapping,
    *,
    only: Optional[Iterable[str]] = None,
    check: str = "size",
    differing: str = "raise",
    max_workers: int = DFLT_MAX_WORKERS,
    attempts: int = DFLT_ATTEMPTS,
    log: Callable[[str], object] = _silent,
) -> list[str]:
    """Bring the tree (or part of it) back under ``root``; return what was created.

    What is already there is not downloaded, so a second call costs no request. A
    download gets its name only once its sha256 matches, so several processes may pull
    the same tree at once. A broken link is replaced; one that leads elsewhere than the
    manifest says is a local path that differs.

    Args:
        only: Relative paths, files or folders; the targets of links under them are
            included. Default: everything. A path the manifest does not know is a ``KeyError``.
        check: How a local file is compared with the manifest: ``"size"``, or
            ``"sha256"`` (reads it).
        differing: What to do with a local file or link that differs: ``"raise"`` before anything
            is downloaded, ``"keep"`` it (it may be newer work), or ``"replace"`` it.

    Raises:
        FileExistsError: a local path differs, and ``differing="raise"``.
        OSError: before downloading, when the disk has no room for it.
        ValueError: a download differs from the manifest, or the manifest names a
            path outside ``root``.
    """
    from s3dol.capabilities import handles

    if check not in ("size", "sha256") or differing not in DIFFERING:
        raise ValueError(f"check={check!r}, differing={differing!r}: see the docstring")
    root = Path(root)
    files, links = manifest["files"], manifest.get("links", {})
    wanted = _with_link_targets(manifest, only)
    for rel in [*wanted, *(links[rel] for rel in wanted if rel in links)]:
        _inside(root, rel)  # all of them, before anything is written

    for rel in wanted:
        _check_stays_inside(root, rel)

    def is_same(rel) -> bool:
        path = root / rel
        if rel in links:  # it leads where the manifest says, however it is written
            return path.exists() and os.path.samefile(path, root / links[rel])
        try:
            info = path.stat()
        except FileNotFoundError:
            return False
        if not stat.S_ISREG(info.st_mode) or info.st_size != files[rel]["size"]:
            return False
        return check == "size" or _sha256_of_file(path) == files[rel]["sha256"]

    entries = [rel for rel in wanted if rel in files or rel in links]
    # A target still to be downloaded makes a link look different: files first, links after.
    todo = [rel for rel in entries if rel in files and not is_same(rel)]
    pending = set(todo)
    relink = [
        rel
        for rel in entries
        if rel in links and (_end(links, rel) in pending or not is_same(rel))
    ]
    # Looked at again: another process may have brought it since the first look.
    differ = {rel for rel in todo if (root / rel).exists() and not is_same(rel)}
    differ |= {
        rel
        for rel in relink
        if (root / rel).exists()
        and not _leads_to(root / rel, root / links[rel])
        and not is_same(rel)
    }
    if differ:
        example = min(differ)
        if differing == "raise":
            raise FileExistsError(
                f"{len(differ)} local path(s) under {root} differ from the manifest, "
                f"e.g. {example!r}: pass differing='keep' or 'replace'"
            )
        if differing == "keep":
            log(f"kept {len(differ)} local path(s) that differ, e.g. {example}")
            todo = [rel for rel in todo if rel not in differ]
            relink = [rel for rel in relink if rel not in differ]
    root.mkdir(parents=True, exist_ok=True)
    need, free = sum(files[rel]["size"] for rel in todo), shutil.disk_usage(root).free
    if need > free:
        raise OSError(f"{need} bytes to download under {root}, {free} bytes free")
    objects = handles(store) if todo else {}

    def pull(rel):
        entry = files[rel]
        path = _parent_made(root, rel)
        part = path.with_name(_PART.format(uuid.uuid4().hex))
        try:
            digest = hashlib.sha256()
            with open(part, "xb") as f:
                for chunk in _read(objects[rel], entry["size"], attempts=attempts):
                    digest.update(chunk)
                    f.write(chunk)
            if digest.hexdigest() != entry["sha256"]:
                raise ValueError(
                    f"{rel!r}: the download's sha256 is not the manifest's"
                )
            if entry.get("executable"):
                mode = part.stat().st_mode
                part.chmod(mode | (mode & 0o444) >> 2)  # x for whoever may read
            os.replace(part, path)
        except BaseException:
            part.unlink(missing_ok=True)
            raise
        log(f"pulled {rel} ({entry['size']} bytes)")

    _for_each(pull, todo, max_workers=max_workers)
    created, wanted_set = list(todo), set(wanted)
    for rel in manifest.get("dirs", ()):
        if rel in wanted_set and not (root / rel).is_dir():
            _parent_made(root, rel).mkdir(exist_ok=True)
            created.append(rel)
    # Which links to make is decided before making any: a chain is broken until its end is.
    missing = [rel for rel in relink if not is_same(rel)]
    for rel in missing:
        _make_link(_parent_made(root, rel), root / links[rel])
    if broken := [rel for rel in missing if not (root / rel).exists()]:
        raise OSError(f"The link {broken[0]!r} under {root} does not resolve")
    return created + missing


# helpers ------------------------------------------------------------------------


def _raise(error):
    raise error


def _as_list(strings: Iterable[str]) -> list[str]:
    """A list, also of one bare string (iterating it would give its characters).

    >>> _as_list("ab"), _as_list(("a", "b"))
    (['ab'], ['a', 'b'])
    """
    return [strings] if isinstance(strings, str) else list(strings)


def _matches(rel: str, patterns: Iterable[str]) -> bool:
    return any(fnmatch(rel, pattern) for pattern in patterns)


def _for_each(func, items, *, max_workers: int) -> list:
    """``func`` of each item in a thread pool; on an error, the rest is not started."""
    with ThreadPoolExecutor(max_workers) as pool:
        futures = [pool.submit(func, item) for item in items]
        try:
            done, _ = wait(futures, return_when=FIRST_EXCEPTION)
            for future in done:
                future.result()  # raises the first error found
            return [future.result() for future in futures]
        except BaseException:
            pool.shutdown(wait=False, cancel_futures=True)
            raise


def _read(handle, size: int, *, attempts: int) -> Iterator[bytes]:
    """The object's first ``size`` bytes, one range at a time, each one retried.

    A connection cut in the middle of a body is not retried by boto3.
    """
    from botocore.exceptions import ClientError

    from s3dol.errors import S3Error

    for offset in range(0, size, _RANGE_BYTES):
        length = min(_RANGE_BYTES, size - offset)
        for attempt in range(1, attempts + 1):
            try:
                chunk = handle.read(offset=offset, length=length)
                break
            except (S3Error, ClientError):  # an answer from S3 (boto3 retried it)
                raise
            except Exception as error:
                if attempt == attempts:
                    raise S3Error(
                        f"{handle.key!r} could not be read ({attempts} attempts): "
                        f"{type(error).__name__}: {error}"
                    ) from error
                time.sleep(2 ** (attempt - 1))
        yield chunk


def _sha256_of_file(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        while chunk := f.read(_RANGE_BYTES):
            digest.update(chunk)
    return digest.hexdigest()


def _entry(path: Path, sha256: str) -> dict:
    info = path.stat()
    entry = {"size": info.st_size, "sha256": sha256}
    if info.st_mode & stat.S_IXUSR and os.name != "nt":
        entry["executable"] = True
    return entry


def _link_target(path: Path, root: Path) -> str:
    """Where the link ``path`` points, relative to ``root``: one step along a chain of
    links, its folder resolved as the system does (``..`` after a linked folder)."""
    if not path.exists():
        raise ValueError(f"The link {str(path)!r} is broken")
    target = os.path.join(os.path.realpath(path.parent), os.readlink(path))
    folder, name = os.path.split(target)
    if name in ("", os.curdir, os.pardir):
        target = os.path.realpath(target)
    else:
        target = os.path.join(os.path.realpath(folder), name)
    try:
        return Path(target).relative_to(os.path.realpath(root)).as_posix()
    except ValueError:
        raise ValueError(
            f"The link {str(path)!r} points outside the tree, at {target!r}"
        ) from None


def _make_link(path: Path, target: Path) -> None:
    """Make ``path`` a relative link to ``target``, in one step (others may be doing it)."""
    part = path.with_name(_PART.format(uuid.uuid4().hex))
    part.symlink_to(
        os.path.relpath(
            os.path.join(os.path.realpath(target.parent), target.name),
            os.path.realpath(path.parent),
        ),
        target_is_directory=target.is_dir(),
    )
    try:
        os.replace(part, path)
    except BaseException:
        part.unlink(missing_ok=True)
        raise


def _leads_to(path: Path, target: Path) -> bool:
    """True if ``path`` is a link written to lead to ``target``, whether or not it is there."""
    if not path.is_symlink():
        return False
    ends = os.path.join(os.path.realpath(path.parent), os.readlink(path))
    return os.path.realpath(ends) == os.path.realpath(target)


def _end(links: Mapping, rel: str) -> str:
    """The file or folder at the end of a chain of links."""
    seen = set()
    while rel in links and rel not in seen:
        seen.add(rel)
        rel = links[rel]
    return rel


def _check_stays_inside(root: Path, rel: str) -> None:
    """Refuse ``rel`` if a local link leads its folder outside ``root``."""
    folder = os.path.realpath((root / rel).parent)  # also when it does not exist yet
    if not Path(folder).is_relative_to(os.path.realpath(root)):
        raise ValueError(
            f"A local link leads the folder of {rel!r} outside {str(root)!r}"
        )


def _parent_made(root: Path, rel: str) -> Path:
    """``root / rel``, its folder made, checked again to stay inside ``root``."""
    _check_stays_inside(root, rel)
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    return path


def _inside(root, rel: str) -> Path:
    """``root / rel``, refusing a path that would leave ``root``.

    >>> _inside("/r", "a/b").as_posix()
    '/r/a/b'
    >>> _inside("/r", "../b")
    Traceback (most recent call last):
      ...
    ValueError: Not a path inside the tree: '../b'
    """
    parts = PurePosixPath(rel).parts
    windows_path = os.name == "nt" and ("\\" in rel or ":" in rel)
    if not parts or rel.startswith("/") or ".." in parts or windows_path:
        raise ValueError(f"Not a path inside the tree: {rel!r}")
    return Path(root).joinpath(*parts)


def _paths(manifest: Mapping) -> list[str]:
    """Every path the manifest names: files, links, empty folders."""
    return [p for kind in ("files", "links", "dirs") for p in manifest.get(kind, ())]


def _at_or_under(manifest: Mapping, path: str) -> list[str]:
    """The manifest's paths that are ``path`` or in the folder ``path``."""
    folder = path.rstrip("/") + "/"
    return [p for p in _paths(manifest) if p == path or p.startswith(folder)]


def _with_link_targets(manifest: Mapping, only: Optional[Iterable[str]]) -> list[str]:
    """The entries under ``only``, and what their links point at, and so on."""
    links = manifest.get("links", {})
    if only is None:
        return _paths(manifest)
    found: set[str] = set()
    todo = _as_list(only)
    while todo:
        path = todo.pop()
        entries = _at_or_under(manifest, path)
        if not entries:
            raise KeyError(f"{path!r} is not in the manifest")
        todo += [links[p] for p in entries if p in links and p not in found]
        found.update(entries)
    return sorted(found)
