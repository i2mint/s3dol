"""fsspec adapter: any s3dol store as an ``fsspec`` filesystem, and back.

``fsspec`` is how pandas, dask, pyarrow and zarr-v3 reach storage, so one adapter
gives s3dol stores to all of them::

    import pandas as pd
    from s3dol.fs import to_fsspec
    fs = to_fsspec(store)                     # an AbstractFileSystem over the store
    pd.read_csv(fs.open("reports/2026.csv"))  # or fs.cat_file, fs.ls, fs.pipe_file...

Paths are keys of the store (its prefix is already applied; a leading ``/`` and an
``s3dol://`` protocol are ignored). The filesystem is as honest as S3 is: a
"directory" exists while some key has its prefix, ``mkdir`` is a no-op, and there is
no rename (``mv`` is copy + delete via fsspec's defaults).

``from_fsspec(fs, root)`` goes the other way: a ``MutableMapping[str, bytes]`` over
any fsspec filesystem path (a thin wrapper of ``fsspec.FSMap``).

Needs ``fsspec`` (the ``fsspec`` extra of this package, or ``fsspec`` itself);
importing this module without it raises an ``ImportError`` that says so. Not
imported by ``import s3dol``.
"""

from __future__ import annotations

import io

try:
    from fsspec import AbstractFileSystem
    from fsspec.spec import AbstractBufferedFile
except ImportError as error:  # pragma: no cover - exercised only without fsspec
    raise ImportError(
        "s3dol.fs needs fsspec: install the 'fsspec' extra of s3dol, or fsspec itself."
    ) from error

from s3dol.capabilities import _leaf_of, handles
from s3dol.capabilities import info as _info_store
from s3dol.errors import KeyNotValid, ObjectNotFound, translating_s3_errors

PROTOCOL = "s3dol"


def _strip(path: str) -> str:
    path = str(path)
    if path.startswith(f"{PROTOCOL}://"):
        path = path[len(f"{PROTOCOL}://") :]
    return path.strip("/")


class _ReadFile(AbstractBufferedFile):
    """A read-only buffered file whose ranges are ranged GETs."""

    def _fetch_range(self, start, end):
        return self.fs.cat_file(self.path, start=start, end=end)


class _WriteFile(io.BytesIO):
    """A write-only file: buffered in memory, one PutObject on ``close``."""

    def __init__(self, fs, path):
        super().__init__()
        self._fs, self._path = fs, path

    def close(self):
        if not self.closed:
            self._fs.pipe_file(self._path, self.getvalue())
        super().close()


class S3dolFileSystem(AbstractFileSystem):
    """An ``fsspec`` filesystem over one unwrapped s3dol bucket store."""

    protocol = PROTOCOL
    cachable = False  # instances wrap a live store object, not hashable arguments

    def __init__(self, store, **storage_options):
        super().__init__(**storage_options)
        self.store = store
        self._handles = handles(store)
        self._infos = _info_store(store)

    @classmethod
    def _strip_protocol(cls, path):
        return _strip(path)

    # -- reading ----------------------------------------------------------- #

    def _file_info(self, path: str):
        try:
            found = self._infos[path]
        except (KeyError, KeyNotValid):
            return None
        return {
            "name": path,
            "size": found.size or 0,
            "type": "file",
            "mtime": found.last_modified,
            "ETag": found.etag,
            "StorageClass": found.storage_class,
        }

    def info(self, path, **kwargs):
        path = self._strip_protocol(path)
        if path:
            file = self._file_info(path)
            if file is not None:
                return file
        if self._has_children(path):
            return {"name": path, "size": 0, "type": "directory"}
        raise FileNotFoundError(path)

    def _has_children(self, path: str) -> bool:
        return any(True for _ in self._list(path, limit=1))

    def _list(self, path: str, *, limit=None):
        """Yield info dicts for the files and sub-directories directly under ``path``."""
        leaf = self.store
        base = f"{leaf.prefix}{path}/" if path else leaf.prefix
        count = 0
        with translating_s3_errors(leaf, operation="ListObjectsV2"):
            for page in leaf._op_list_pages(delimiter=leaf.delimiter, prefix=base):
                for row in page.get("CommonPrefixes", ()):
                    name = leaf._key_of_id(row["Prefix"]).rstrip("/")
                    yield {"name": name, "size": 0, "type": "directory"}
                    count += 1
                    if limit and count >= limit:
                        return
                for row in page.get("Contents", ()):
                    key = leaf._key_of_id(row["Key"])
                    if key.endswith("/") and key[:-1] == path:
                        continue  # the "folder marker" object of this very directory
                    yield {
                        "name": key,
                        "size": row.get("Size", 0),
                        "type": "file",
                        "mtime": row.get("LastModified"),
                        "ETag": row.get("ETag"),
                    }
                    count += 1
                    if limit and count >= limit:
                        return

    def ls(self, path, detail=True, **kwargs):
        path = self._strip_protocol(path)
        rows = list(self._list(path))
        if not rows and path:
            single = self._file_info(path)
            if single is None:
                raise FileNotFoundError(path)
            rows = [single]  # ls of a file lists the file, like a local filesystem
        return rows if detail else [row["name"] for row in rows]

    def cat_file(self, path, start=None, end=None, **kwargs):
        path = self._strip_protocol(path)
        handle = self._handles[path]
        if (start is not None and start < 0) or (end is not None and end < 0):
            size = self.info(path)["size"]
            start = size + start if start is not None and start < 0 else start
            end = size + end if end is not None and end < 0 else end
        try:
            if start is None and end is None:
                return handle.read()
            offset = start or 0
            if end is None:
                return handle.read(offset=offset)
            if end <= offset:
                return b""
            return handle.read(offset=offset, length=end - offset)
        except ObjectNotFound:
            raise FileNotFoundError(path) from None

    def _open(self, path, mode="rb", block_size=None, autocommit=True, **kwargs):
        path = self._strip_protocol(path)
        if mode == "rb":
            size = self.info(path)["size"]  # FileNotFoundError if absent
            return _ReadFile(self, path, mode="rb", block_size=block_size, size=size)
        if mode == "wb":
            return _WriteFile(self, path)
        raise NotImplementedError(
            f"s3dol.fs opens 'rb' and 'wb' only (S3 has no append or in-place edit); "
            f"got {mode!r}."
        )

    # -- writing ----------------------------------------------------------- #

    def pipe_file(self, path, value, **kwargs):
        self._handles[self._strip_protocol(path)].write(bytes(value))

    def rm_file(self, path):
        path = self._strip_protocol(path)
        try:
            self._handles[path].delete()
        except ObjectNotFound:
            raise FileNotFoundError(path) from None

    def _rm(self, path):
        self.rm_file(path)

    def mkdir(self, path, create_parents=True, **kwargs):
        """No-op: S3 has no directories, a prefix exists once a key has it."""

    def makedirs(self, path, exist_ok=False):
        """No-op (see :meth:`mkdir`)."""

    def rmdir(self, path):
        """No-op: a prefix with no keys is already gone."""

    def modified(self, path):
        return self.info(path).get("mtime")


def to_fsspec(store) -> S3dolFileSystem:
    """An ``fsspec`` filesystem over ``store`` (an unwrapped s3dol bucket store)."""
    return S3dolFileSystem(_leaf_of(store, fn="to_fsspec"))


def from_fsspec(fs, root: str = "", *, create: bool = False):
    """A ``MutableMapping[str, bytes]`` over ``root`` of any fsspec filesystem
    (``fsspec.FSMap``), so a local, GCS, HTTP... location reads like an s3dol store."""
    from fsspec import FSMap

    return FSMap(root, fs, create=create)
