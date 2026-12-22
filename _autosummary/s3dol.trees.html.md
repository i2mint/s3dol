# s3dol.trees

A local folder to a store and back: push, verify and pull a tree by its manifest.

A *manifest* is a plain, JSON-able `dict` that says what the tree holds:
`{"version": 1, "files": {path: {"size", "sha256"}}, "links": {path: target}, "dirs": [path]}`
(`dirs` are the empty folders; an executable file has `"executable": True`; other
modes, owners and times are not kept). It is what makes the round trip checkable, and it
carries what an object store cannot hold, above all symbolic links (a Hugging Face cache
is mostly links). Where the manifest is kept is the caller’s choice (`s3dol.S3Jsons` is
a store for it). Extra top-level keys are ignored.

```pycon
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
```

What `verify_tree` finds wrong is sent again with `push_tree(..., keys=problems)`.
Nothing here deletes anything, locally or in the store, and `pull_tree` replaces a local
file that differs only when asked to (`differing="replace"`).

### Module Attributes

| [`DFLT_MAX_WORKERS`](#s3dol.trees.DFLT_MAX_WORKERS)   | Files moved at the same time.                                                                                          |
|---------------------------------------------------------------------|------------------------------------------------------------------------------------------------------------------------|
| [`DFLT_ATTEMPTS`](#s3dol.trees.DFLT_ATTEMPTS)      | Reads of one part of an object before its error is final (waits 1, 2, 4.                                               |
| [`DIFFERING`](#s3dol.trees.DIFFERING)          | What [`pull_tree()`](#s3dol.trees.pull_tree) may do with a local file that is not the manifest's. |

### Functions

| [`pull_tree`](#s3dol.trees.pull_tree)(store, root, manifest, \*[, only, ...])   | Bring the tree (or part of it) back under `root`; return what was created.       |
|------------------------------------------------------------------------------------------------------|----------------------------------------------------------------------------------|
| [`push_tree`](#s3dol.trees.push_tree)(store, root, manifest, \*[, ...])         | Upload the manifest's files that `store` does not have; return their keys.       |
| [`tree_manifest`](#s3dol.trees.tree_manifest)(root, \*[, exclude, sha256_of, ...])  | The files (size, sha256), symbolic links and empty folders of the folder `root`. |
| [`verify_tree`](#s3dol.trees.verify_tree)(store, manifest, \*[, keys, ...])       | Read every file back from `store` and compare its sha256: `{key: problem}`.      |

### s3dol.trees.DFLT_ATTEMPTS *= 4*

Reads of one part of an object before its error is final (waits 1, 2, 4… s between).

### s3dol.trees.DFLT_MAX_WORKERS *= 8*

Files moved at the same time.

### s3dol.trees.DIFFERING *= ('raise', 'keep', 'replace')*

What [`pull_tree()`](#s3dol.trees.pull_tree) may do with a local file that is not the manifest’s.

### s3dol.trees.pull_tree(store, root, manifest, \*, only=None, check='size', differing='raise', max_workers=8, attempts=4, log=<function \_silent>)

Bring the tree (or part of it) back under `root`; return what was created.

What is already there is not downloaded, so a second call costs no request. A
download gets its name only once its sha256 matches, so several processes may pull
the same tree at once. A broken link is replaced; one that leads elsewhere than the
manifest says is a local path that differs.

* **Parameters:**
  * **only** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`Iterable`](https://docs.python.org/3/library/collections.abc.html#collections.abc.Iterable)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str)]]) – Relative paths, files or folders; the targets of links under them are
    included. Default: everything. A path the manifest does not know is a `KeyError`.
  * **check** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – How a local file is compared with the manifest: `"size"`, or
    `"sha256"` (reads it).
  * **differing** ([`str`](https://docs.python.org/3/builtins/stdtypes.html#str)) – What to do with a local file or link that differs: `"raise"` before anything
    is downloaded, `"keep"` it (it may be newer work), or `"replace"` it.
* **Raises:**
  * [**FileExistsError**](https://docs.python.org/3/builtins/exceptions.html#FileExistsError) – a local path differs, and `differing="raise"`.
  * [**OSError**](https://docs.python.org/3/builtins/exceptions.html#OSError) – before downloading, when the disk has no room for it.
  * [**ValueError**](https://docs.python.org/3/builtins/exceptions.html#ValueError) – a download differs from the manifest, or the manifest names a
        path outside `root`.
* **Return type:**
  [`list`](https://docs.python.org/3/builtins/stdtypes.html#list)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str)]

### s3dol.trees.push_tree(store, root, manifest, \*, previous=None, keys=None, max_workers=8, log=<function \_silent>)

Upload the manifest’s files that `store` does not have; return their keys.

A file is skipped when the store holds an object of its size, unless
`previous` (the manifest of the last push) gives it another sha256. An equal
size proves nothing about the content, so call [`verify_tree()`](#s3dol.trees.verify_tree) afterwards, and
give what it found to `keys`: those files are sent whatever the store holds.

* **Return type:**
  [`list`](https://docs.python.org/3/builtins/stdtypes.html#list)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str)]

### s3dol.trees.tree_manifest(root, `*`, exclude=(), sha256_of=None, max_workers=8)

The files (size, sha256), symbolic links and empty folders of the folder `root`.

* **Parameters:**
  * **root** – The folder.
  * **exclude** ([`Iterable`](https://docs.python.org/3/library/collections.abc.html#collections.abc.Iterable)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str)]) – `fnmatch` patterns of relative paths to leave out (`*` also
    matches `/`): `"*/.cache/*"`.
  * **sha256_of** ([`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`Callable`](https://docs.python.org/3/library/collections.abc.html#collections.abc.Callable)[[[`Path`](https://docs.python.org/3/library/pathlib.html#pathlib.Path)], [`str`](https://docs.python.org/3/builtins/stdtypes.html#str)]]) – How to hash a file (default: read it); pass a lookup to reuse
    digests already computed.
  * **max_workers** ([`int`](https://docs.python.org/3/builtins/functions.html#int)) – Files hashed at the same time.
* **Return type:**
  [`dict`](https://docs.python.org/3/builtins/stdtypes.html#dict)

What a killed [`pull_tree()`](#s3dol.trees.pull_tree) left unfinished (`.s3dol-*.part`) is left out.

* **Raises:**
  [**ValueError**](https://docs.python.org/3/builtins/exceptions.html#ValueError) – for what could not be restored, which would be a silent loss: a
      link that is broken or points outside `root` or at something excluded,
      a socket, pipe or device.
* **Return type:**
  [*dict*](https://docs.python.org/3/builtins/stdtypes.html#dict)

### s3dol.trees.verify_tree(store, manifest, \*, keys=None, max_workers=8, attempts=4, log=<function \_silent>)

Read every file back from `store` and compare its sha256: `{key: problem}`.

Nothing is written to disk. `keys` limits the check, for instance to the ones just
pushed again. A read that keeps failing is that key’s problem, not an exception.

* **Return type:**
  [`dict`](https://docs.python.org/3/builtins/stdtypes.html#dict)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str), [`str`](https://docs.python.org/3/builtins/stdtypes.html#str)]
