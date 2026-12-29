# s3dol

s3 (through boto3) with a simple (dict-like or list-like) interface

To install:	`pip install s3dol`

[Documentation](https://i2mint.github.io/s3dol/)

## Quick start

```python
import s3dol

s = s3dol.s3_store("my-bucket")  # MutableMapping[str, bytes]
s["hello.txt"] = b"world"
s["hello.txt"]  # b'world'
list(s)
"hello.txt" in s
del s["hello.txt"]

s = s3dol.s3_store("my-bucket", prefix="logs/")  # scoped to a prefix
s = s3dol.s3_store("open-data", anon=True)  # public bucket, no credentials
s = s3dol.s3_store("b", preset="minio", endpoint_url="http://localhost:9000")
```

Starting from nothing (the default never creates a bucket from a typo):

```python
s = s3dol.s3_store("brand-new-bucket", on_missing_bucket="create")
```

**Big objects go through the same interface** — no `upload_multipart` method:

```python
s["video.mp4"] = s3dol.Filepath("/tmp/video.mp4")  # streamed, multipart above 8 MiB
s["stream.bin"] = s3dol.Chunks(chunk_iterator)  # never fully in memory
```

**Keyed capabilities are stores you index**, not methods (a `dol` key wrapper
hands a method the *unmapped* key — so s3dol has none):

```python
s3dol.handles(s)["video.mp4"].read(offset=0, length=1024)  # ranged read
s3dol.handles(s)["video.mp4"].url(expires_in=3600)  # presigned URL
s3dol.urls(s)["video.mp4"]  # ...or directly
s3dol.info(s)["video.mp4"].size  # one HeadObject
```

Everything else is a free function taking the store first:

```python
s3dol.sub(s, "folder/")
s3dol.prefixes(s)
s3dol.delete_many(s, ["a", "b"])
s3dol.delete_bucket(endpoint, "name", force=True)
s3dol.put_if_absent(s, "k", b"v")  # True if written, False if "k" already existed
```

`put_if_absent` is one atomic conditional request (`If-None-Match: *`), so racing writers get exactly one `True`, unlike `key in s` then `s[key] = v`. For write-once on every `s[k] = v`, build the store with `writes=s3dol.put_if_absent_writes()`: an existing key raises `s3dol.KeyExists`. Both need a provider that supports conditional writes (AWS S3 since 2024-08), and `mock_s3(writes=...)` honours it so the race path is testable.

Writes send a `Content-Type` guessed from the key (`song.mp3` lands as `audio/mpeg`, so browsers and Safari play it from a presigned URL). Choose otherwise per store with `writes=s3dol.transfer_writes(content_type=...)` (also `simple_writes`, `put_if_absent_writes`): `"guess"` (default; never guesses browser-active types such as html or svg, which stay downloads, and labels `.gz` as `application/gzip`), `None` (send none, S3 stores `binary/octet-stream`), a fixed MIME string, or a module-level `callable(key)`.

Interrupted large writes leave in-flight multipart uploads that S3 keeps billing for. `s3dol.in_flight_uploads(s)` is a mapping of them, `(key, upload_id) -> InFlightUpload`, and `del` aborts one (a gone upload is a `KeyError`). Clearing them all is `for k in list(uploads): del uploads[k]`. Iteration lists the live state; there is no `len`, since a length is a full listing.

`s3dol.object_versions(s)` is the same shape for versioned buckets: `(key, version_id) -> ObjectVersion` (delete markers included, `is_delete_marker`), listing from `ListObjectVersions`, and `del` removes that one version **permanently** (on a delete marker, it brings the object back), so it is refused unless you ask: `s3dol.object_versions(s, permanent_delete=True)`. Metadata only: read a version’s bytes through the handle’s `client` with `VersionId`.

`s3dol.object_tags(s)[key]` is that object’s (latest version’s) tags as a `MutableMapping[str, str]` (at most 10; a missing object raises `S3Error`, not `KeyError`, so `.get` cannot hide it), live against S3: each read is a `GetObjectTagging`, and since S3 replaces the whole set, each write is a read-modify-write (not atomic; `update` and `.replace(d)` do one for the batch, `.clear()` deletes them all).

`s3dol.object_metadata(s)[key]` is the object’s user metadata (`x-amz-meta-*`) as a `MutableMapping[str, str]`. Reading is a `HeadObject`. **Writing copies the object onto itself** (S3’s only way to change metadata): a copy’s cost, objects of at most 5 GiB, a new `LastModified` (and, on a versioned bucket, a new version: storage grows with each edit), ACLs reset to the bucket default; the storage class, encryption (not SSE-C), object lock and the standard headers are carried over, and the copy is conditional on what was read, so a concurrent change is an `S3Error`, not a lost update. Keys are lower-cased by S3, values ASCII.

`s3dol.bucket_config(s)` is the bucket’s configuration as one `MutableMapping`: `cfg["lifecycle"]`, `["cors"]`, `["policy"]` (a dict here, JSON on the wire), `["encryption"]`, `["tagging"]`, `["versioning"]`, … fifteen sub-resources, from a table (`s3dol.subresources.S3_BUCKET_CONFIG`), values in boto’s own shapes. `cfg[name] = value` is the `Put`, `del` the `Delete` (`NotSupported` for ones S3 cannot remove, like versioning; on AWS, `del` of encryption or public-access-block means “back to the default”), a name that is not set is a `KeyError` and absent from `in` and iteration. These writes change the bucket, not an object: a bad policy can lock you out and a public one exposes data; nothing second-guesses them. Iterating makes one request per table row. The mapping layer (`SubresourceMapping`) takes any boto3 service’s Get/Put/Delete triples.

`s3dol.object_annotations(s)[key]` is the object’s annotations as a `MutableMapping[str, bytes]`: named payloads (1 byte to 1 MiB of **UTF-8 text** (encode binary, e.g. Base64), up to 1,000 per object) hanging off the object, so `ann = s3dol.object_annotations(s)['song.mp3']; ann['embedding'] = base64.b64encode(vec)`. The first S3 feature that is a nested store. **AWS only**, and it needs a botocore that has `PutObjectAnnotation` (1.44 does); anywhere else it raises `NotSupported` saying why. A missing annotation is a `KeyError`; a missing object is an `S3Error`.

`s3dol.fs.to_fsspec(store)` is an `fsspec` filesystem over a store, which is how pandas, dask, pyarrow and zarr-v3 reach storage: `pd.read_csv(to_fsspec(s).open('reports/2026.csv'))`. Paths are the store’s keys; `ls`, `info`, `cat_file` (ranged), `open('rb'/'wb')`, `pipe_file` and `rm` work, `mkdir` is a no-op (S3 has no directories), there is no append, and `copy`/`mv` read then write (no server-side copy). `'xb'` is not supported. `s3dol.fs.from_fsspec(fs, root)` goes the other way (an `FSMap`). Needs the `fsspec` extra; `import s3dol` never imports it.

`s3dol.aio.aio(store)` is the awaitable view: `await a.get(k)`, `a.set`, `a.delete`, `a.contains`, `async for k in a`, `a.items()`, and `get_many`/`set_many`/`delete_many` that run concurrently up to `max_concurrency` (default 10, botocore’s connection-pool size: a dedicated thread pool that caps calls across every event loop sharing the object). Every call runs the sync store in a worker thread, so it works for any store and any dol wrapper with no extra dependency; it is not a native async client (`run=` swaps the executor, nothing more; a native aiobotocore backend would be a separate class with these method names). Not imported by `import s3dol`.

**A whole folder**, checked and restorable: `m = s3dol.tree_manifest(root)` lists its files (size, sha256), symbolic links and empty folders as a plain dict (keep it wherever you like, e.g. in an `S3Jsons` store); `s3dol.push_tree(s, root, m)` uploads what is not there yet (run it again to resume); `s3dol.verify_tree(s, m)` reads every object back and returns `{key: problem}`, which `push_tree(..., keys=problems)` sends again; `s3dol.pull_tree(s, root, m, only=["models/x"])` brings back what is missing locally, including what the links under `only` point at. S3 has no links, so they live in the manifest, and a Hugging Face cache survives the round trip. Nothing is ever deleted, and a local file that differs is replaced only with `differing="replace"`.

**Test without a cloud** — no network, no docker, no moto:

```python
from s3dol.testing import mock_s3, run_conformance


def test_my_service():
    assert MediaService(mock_s3(data={"a.mp4": b"..."})).play("a.mp4")
```

`run_conformance(make_store)` is exported too: run the same laws against your
own store (or a sibling `*dol` package’s).

## Heads-up: v1 is coming — run `s3dol.diagnose()` now

A major, behaviour-clarifying v1 is in progress
(design: [`misc/docs/architecture.md`](misc/docs/architecture.md) and the ADRs in
[`misc/docs/decisions/`](misc/docs/decisions/)). Today’s `S3Store` will keep
working through a compatibility shim, but a few v0 behaviours were bugs
(e.g. an explicit `endpoint_url=` being silently dropped whenever
`AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY` are exported) and v1 fixes them —
which can *move where your data goes*.

Before upgrading to v1, run the diagnosis with the same arguments you pass
`S3Store` today, in the environment you deploy in:

```python
import s3dol

s3dol.diagnose(bucket_name="my-bucket", endpoint_url="...", path="...")
```

It prints what resolves (endpoint, region, signing, credential *source* — never
a secret), where each value came from, and a **v0-vs-v1 divergence table**
telling you whether the upgrade changes anything for your call. It never
raises; a failing resolution is part of the report.

## Set up credentials

Recommended prerequisite to make getting started easier but not required.

### Option 1: [Environment Variables](https://docs.aws.amazon.com/cli/latest/userguide/cli-configure-envvars.html)

```default
export AWS_ACCESS_KEY_ID=AKIAIOSFODNN7EXAMPLE
export AWS_SECRET_ACCESS_KEY=wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY
export AWS_DEFAULT_REGION=us-west-2
```

### Option 2: [Configure Default Profile in Credentials File](https://docs.aws.amazon.com/cli/latest/userguide/cli-configure-files.html)

Add credentails in `~/.aws/credentials`

```default
[default]
aws_access_key_id = AKIAIOSFODNN7EXAMPLE
aws_secret_access_key = wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY
```

### Option 3: [Configure Default Profile with AWS CLI](https://docs.aws.amazon.com/cli/latest/reference/configure/)

[Install AWS CLI](https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html)

```bash
brew instal awscli
```

Set credentails with CLI

```bash
aws configure
AWS Access Key ID [None]: AKIAIOSFODNN7EXAMPLE
AWS Secret Access Key [None]: wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY
Default region name [None]: us-west-2
Default output format [None]:
```
