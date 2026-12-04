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
no server-side rename (``copy`` and ``mv`` read then write, so they move the bytes
through this process). ``info``, ``exists`` and ``isdir`` cost a request each (a HEAD,
plus a LIST for a directory): there is no directory cache.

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

from s3dol.capabilities import _leaf_of, handles, put_if_absent
from s3dol.capabilities import info as _info_store
from s3dol.errors import KeyNotValid, code_of, ObjectNotFound, translating_s3_errors

PROTOCOL = "s3dol"


def _strip(path):
    if isinstance(path, (list, tuple)):
        return [_strip(p) for p in path]
    path = str(path)
    if path.startswith(f"{PROTOCOL}://"):
        path = path[len(f"{PROTOCOL}://") :]
    return path.strip("/")


class _ReadFile(AbstractBufferedFile):
    """A read-only buffered file whose ranges are ranged GETs."""

    def _fetch_range(self, start, end):
        return self.fs.cat_file(self.path, start=start, end=end)


class _WriteFile(io.BytesIO):
    """A write-only file: buffered in memory, one PutObject on a clean ``close``.

    An exception inside ``with fs.open(...)`` discards the data instead of
    uploading it; inside an fsspec transaction the upload waits for ``commit``.
    """

    def __init__(self, fs, path, *, autocommit=True):
        super().__init__()
        self._fs, self._path, self._autocommit = fs, path, autocommit
        self._discarded = False

    def __exit__(self, exc_type, exc, tb):
        if exc_type is not None:
            self.discard()
        return super().__exit__(exc_type, exc, tb)

    def close(self):
        if not self.closed:
            if self._autocommit and not self._discarded:
                self._fs.pipe_file(self._path, self.getvalue())
            self._kept = None if self._autocommit else self.getvalue()
        super().close()

    def commit(self):
        if self._kept is not None and not self._discarded:
            self._fs.pipe_file(self._path, self._kept)
        self._kept = None

    def discard(self):
        self._discarded = True
        self._kept = None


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
            start = max(0, size + start) if start is not None and start < 0 else start
            end = max(0, size + end) if end is not None and end < 0 else end
        from botocore.exceptions import ClientError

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
        except ClientError as error:
            if code_of(error) == "InvalidRange":  # a range past the end: nothing left
                return b""
            raise

    def _open(
        self,
        path,
        mode="rb",
        block_size=None,
        autocommit=True,
        cache_type="readahead",
        cache_options=None,
        **kwargs,
    ):
        path = self._strip_protocol(path)
        if mode == "rb":
            size = self.info(path)["size"]  # FileNotFoundError if absent
            return _ReadFile(
                self,
                path,
                mode="rb",
                block_size=block_size,
                size=size,
                cache_type=cache_type,
                cache_options=cache_options,
            )
        if mode == "wb":
            return _WriteFile(self, path, autocommit=autocommit)
        raise NotImplementedError(
            f"s3dol.fs opens 'rb' and 'wb' only (S3 has no append or in-place edit); "
            f"got {mode!r}."
        )

    # -- writing ----------------------------------------------------------- #

    def pipe_file(self, path, value, mode="overwrite", **kwargs):
        path = self._strip_protocol(path)
        if isinstance(value, str):
            raise TypeError("pipe_file takes bytes; encode the str first.")
        if mode == "create":
            if not put_if_absent(self.store, path, bytes(value)):
                raise FileExistsError(path)
            return
        self._handles[path].write(bytes(value))

    def rm_file(self, path):
        path = self._strip_protocol(path)
        # fsspec's rm() calls this on directories too, after expand_path has already
        # raised FileNotFoundError for a path that does not exist: a non-file is a no-op.
        if self._file_info(path) is not None:
            self._handles[path].delete()

    def rm(self, path, recursive=False, maxdepth=None):
        for p in [path] if isinstance(path, str) else path:
            if not any(c in str(p) for c in "*?["):
                self.info(p)  # FileNotFoundError for a path that does not exist
        super().rm(path, recursive=recursive, maxdepth=maxdepth)

    def cp_file(self, path1, path2, **kwargs):
        """Copy by reading and writing (the bytes pass through this process)."""
        self.pipe_file(path2, self.cat_file(path1))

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
