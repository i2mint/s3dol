"""A local folder to a store and back: push, verify and pull a tree by its manifest.

A *manifest* is a plain, JSON-able ``dict`` that says what the tree holds:
``{"files": {relative path: {"size", "sha256"}}, "links": {relative path: target}}``.
It is what makes the round trip checkable, and it carries the one thing an object
store cannot hold: symbolic links (a Hugging Face cache is mostly links). Where the
manifest is kept is the caller's choice (``s3dol.S3Jsons`` is a store for it).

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

Nothing here deletes anything, locally or in the store.
"""

from __future__ import annotations

import hashlib
import os
import shutil
import tempfile
from collections.abc import Callable, Iterable, Mapping
from concurrent.futures import ThreadPoolExecutor
from fnmatch import fnmatch
from pathlib import Path, PurePosixPath
from typing import Optional

from s3dol.values import Filepath

#: Files moved at the same time (each large one is itself sent in parallel parts).
DFLT_MAX_WORKERS = 8
_CHUNK_BYTES = 8 * 2**20


def tree_manifest(
    root,
    *,
    exclude: Iterable[str] = (),
    sha256_of: Optional[Callable[[Path], str]] = None,
    max_workers: int = DFLT_MAX_WORKERS,
) -> dict:
    """The files (size, sha256) and symbolic links of the folder ``root``.

    Args:
        root: The folder.
        exclude: ``fnmatch`` patterns of relative paths to leave out (``*`` also
            matches ``/``): ``"*/.cache/*"``.
        sha256_of: How to hash a file (default: read it); pass a lookup to reuse
            digests already computed.
        max_workers: Files hashed at the same time.

    A link must point inside ``root`` at something that exists, else ``ValueError``:
    a link nobody can restore would be a silent loss.
    """
    root = Path(root)
    if not root.is_dir():
        raise NotADirectoryError(str(root))
    exclude = tuple(exclude)
    files, links = [], {}
    for folder, dirnames, filenames in os.walk(root, onerror=_raise):
        for name in dirnames + filenames:
            path = Path(folder, name)
            rel = path.relative_to(root).as_posix()
            if any(fnmatch(rel, pattern) for pattern in exclude):
                continue
            if path.is_symlink():
                links[rel] = _link_target(path, root)
            elif path.is_file():
                files.append(rel)
    with ThreadPoolExecutor(max_workers) as pool:
        digests = list(
            pool.map(sha256_of or _sha256_of_file, (root / f for f in files))
        )
    entries = {
        rel: {"size": (root / rel).stat().st_size, "sha256": digest}
        for rel, digest in zip(files, digests)
    }
    manifest = {
        "files": dict(sorted(entries.items())),
        "links": dict(sorted(links.items())),
    }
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
    max_workers: int = DFLT_MAX_WORKERS,
    log: Callable[[str], object] = lambda message: None,
) -> list[str]:
    """Upload the manifest's files that ``store`` does not have; return their keys.

    A file is skipped when the store holds an object of its size, unless
    ``previous`` (the manifest of the last push) gives it another sha256. An equal
    size proves nothing about the content, so call :func:`verify_tree` afterwards.
    """
    from s3dol.capabilities import listed_info

    files = manifest["files"]
    before = (previous or {}).get("files", {})
    there = {key: info.size for key, info in listed_info(store).items()}

    def is_there(rel) -> bool:
        same = before.get(rel, files[rel])["sha256"] == files[rel]["sha256"]
        return same and there.get(rel) == files[rel]["size"]

    todo = [rel for rel in files if not is_there(rel)]

    def push(rel):
        store[rel] = Filepath(str(_inside(root, rel)))
        log(f"pushed {rel} ({files[rel]['size']} bytes)")

    _for_each(push, todo, max_workers=max_workers)
    return todo


def verify_tree(
    store,
    manifest: Mapping,
    *,
    keys: Optional[Iterable[str]] = None,
    max_workers: int = DFLT_MAX_WORKERS,
    log: Callable[[str], object] = lambda message: None,
) -> dict[str, str]:
    """Read every file back from ``store`` and compare its sha256: ``{key: problem}``.

    Streams (nothing is written to disk). ``keys`` limits the check, for instance to
    the ones just pushed again.
    """
    from s3dol.capabilities import handles
    from s3dol.errors import ObjectNotFound

    objects = handles(store)

    def problem(rel):
        digest = hashlib.sha256()
        try:
            for chunk in objects[rel].stream(chunk_size=_CHUNK_BYTES):
                digest.update(chunk)
        except ObjectNotFound:
            return "missing"
        matches = digest.hexdigest() == manifest["files"][rel]["sha256"]
        log(f"{'verified' if matches else 'MISMATCH'} {rel}")
        return None if matches else "sha256 differs"

    keys = list(manifest["files"] if keys is None else keys)
    results = _for_each(problem, keys, max_workers=max_workers)
    return {rel: found for rel, found in zip(keys, results) if found}


def pull_tree(
    store,
    root,
    manifest: Mapping,
    *,
    only: Optional[Iterable[str]] = None,
    max_workers: int = DFLT_MAX_WORKERS,
    log: Callable[[str], object] = lambda message: None,
) -> list[str]:
    """Bring the tree (or part of it) back under ``root``; return what was created.

    A local file of the manifest's size is kept, and so is any existing link, so a
    second call costs no request. A download gets its name only once its sha256 matches.

    Args:
        only: Relative paths, files or folders; the targets of links under them are
            included. Default: everything. A path the manifest does not know is a ``KeyError``.

    Raises:
        OSError: before downloading, when the disk has no room for it.
        ValueError: a download differs from the manifest, or the manifest names a
            path outside ``root``.
    """
    from s3dol.capabilities import handles

    root = Path(root)
    files, links = manifest["files"], manifest.get("links", {})
    wanted = _with_link_targets(manifest, only)
    for rel in wanted:  # before anything is written
        _inside(root, rel)
        if rel in links:
            _inside(root, links[rel])

    def is_here(rel) -> bool:
        path = root / rel
        return path.is_file() and path.stat().st_size == files[rel]["size"]

    todo = [rel for rel in wanted if rel in files and not is_here(rel)]
    if todo:
        root.mkdir(parents=True, exist_ok=True)
        need, free = (
            sum(files[rel]["size"] for rel in todo),
            shutil.disk_usage(root).free,
        )
        if need > free:
            raise OSError(f"{need} bytes to download under {root}, {free} bytes free")
    objects = handles(store) if todo else {}

    def pull(rel):
        path = root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        fd, part = tempfile.mkstemp(dir=path.parent, prefix=".", suffix=".part")
        try:
            digest = hashlib.sha256()
            with os.fdopen(fd, "wb") as f:
                for chunk in objects[rel].stream(chunk_size=_CHUNK_BYTES):
                    digest.update(chunk)
                    f.write(chunk)
            if digest.hexdigest() != files[rel]["sha256"]:
                raise ValueError(
                    f"{rel!r}: the download's sha256 is not the manifest's"
                )
            os.chmod(part, 0o644)  # mkstemp makes it private to this user
            os.replace(part, path)
        except BaseException:
            Path(part).unlink(missing_ok=True)
            raise
        log(f"pulled {rel} ({files[rel]['size']} bytes)")

    _for_each(pull, todo, max_workers=max_workers)
    created = list(todo)
    for rel in (r for r in wanted if r in links):
        path = root / rel
        if not os.path.lexists(path):
            path.parent.mkdir(parents=True, exist_ok=True)
            path.symlink_to(os.path.relpath(root / links[rel], path.parent))
            created.append(rel)
    return created


# helpers ------------------------------------------------------------------------


def _raise(error):
    raise error


def _for_each(func, items, *, max_workers: int) -> list:
    """``func`` of each item in a thread pool; on an error, the rest is not started."""
    with ThreadPoolExecutor(max_workers) as pool:
        futures = [pool.submit(func, item) for item in items]
        try:
            return [future.result() for future in futures]
        except BaseException:
            pool.shutdown(wait=False, cancel_futures=True)
            raise


def _sha256_of_file(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        while chunk := f.read(_CHUNK_BYTES):
            digest.update(chunk)
    return digest.hexdigest()


def _link_target(path: Path, root: Path) -> str:
    """Where the link ``path`` points, relative to ``root`` (one step, not resolved)."""
    target = os.path.normpath(os.path.join(path.parent, os.readlink(path)))
    for base in (os.path.abspath(root), os.path.realpath(root)):
        rel = os.path.relpath(os.path.abspath(target), base)
        if rel.split(os.sep)[0] != os.pardir:
            return Path(rel).as_posix()
    raise ValueError(f"The link {str(path)!r} points outside the tree, at {target!r}")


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
    if (
        not parts
        or rel.startswith("/")
        or ".." in parts
        or "\\" in rel
        or ":" in parts[0]
    ):
        raise ValueError(f"Not a path inside the tree: {rel!r}")
    return Path(root).joinpath(*parts)


def _at_or_under(manifest: Mapping, path: str) -> list[str]:
    """The manifest's files and links that are ``path`` or in the folder ``path``."""
    folder = path.rstrip("/") + "/"
    return [
        rel
        for kind in ("files", "links")
        for rel in manifest.get(kind, {})
        if rel == path or rel.startswith(folder)
    ]


def _with_link_targets(manifest: Mapping, only: Optional[Iterable[str]]) -> list[str]:
    """The entries under ``only``, and what their links point at, and so on."""
    links = manifest.get("links", {})
    if only is None:
        return [*manifest["files"], *links]
    if isinstance(only, str):
        only = [only]
    found: dict[str, None] = {}
    todo = list(only)
    while todo:
        path = todo.pop()
        entries = _at_or_under(manifest, path)
        if not entries:
            raise KeyError(f"{path!r} is not in the manifest")
        for rel in entries:
            if rel not in found:
                found[rel] = None
                if rel in links:
                    todo.append(links[rel])
    return sorted(found)
