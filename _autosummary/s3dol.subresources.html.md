# s3dol.subresources

Bucket sub-resources as one mapping, driven by a table (`Subresource` specs).

S3 exposes a bucket’s configuration as a family of Get/Put/Delete call triples
(lifecycle, cors, policy, encryption, tagging, versioning, …). They all have the
same shape, so one [`SubresourceMapping`](#s3dol.subresources.SubresourceMapping) serves them all from a table of
[`Subresource`](#s3dol.subresources.Subresource) rows instead of one method each:

```default
cfg = s3dol.bucket_config(store)
cfg["lifecycle"] = {"Rules": [...]}     # PutBucketLifecycleConfiguration
cfg["lifecycle"]                        # GetBucketLifecycleConfiguration
del cfg["lifecycle"]                    # DeleteBucketLifecycle
"cors" in cfg                           # False when none is set
cfg["policy"] = {...}                   # a dict (or a JSON string)
```

The mapping layer here knows nothing about S3: it takes a table and a `call`
(`call(method_name, **kwargs) -> response dict`) and an `is_absent` predicate,
so the same code serves any boto3 service whose sub-resources follow the triple
(DynamoDB tables, SQS queues, Secrets Manager secrets). [`S3_BUCKET_CONFIG`](#s3dol.subresources.S3_BUCKET_CONFIG) is
the S3 table; `s3dol.bucket_config` binds it to a store’s client and bucket.

Values are the botocore shapes (what the `Get` returns, what the `Put` takes),
with the response metadata removed, so nothing is translated that boto’s own
documentation does not describe. `policy` is the one exception: it is a JSON
string on the wire and a `dict` here (a `str` is accepted on write).

A refused read (`AccessDenied`) on any row aborts iteration. On AWS, encryption,
public-access-block and ownership controls always have a default, so `del` on them
means “back to the default”. Iterating tries every row of the table (one request each) and yields the ones that
are set; `len` does the same. Prefer `"name" in cfg` and `cfg["name"]`.

### Module Attributes

| [`S3_BUCKET_CONFIG`](#s3dol.subresources.S3_BUCKET_CONFIG)   | The S3 bucket sub-resources reachable through the same `boto3.client('s3')` a MinIO or R2 user holds (the "endpoint test"); a provider that lacks one answers `NotImplemented`, which iteration skips.   |
|---------------------------------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|

### Classes

| [`Subresource`](#s3dol.subresources.Subresource)(name, get, put, put_param[, ...])   | One row of the table: how a named sub-resource is read, written, removed.   |
|--------------------------------------------------------------------------------------------------|-----------------------------------------------------------------------------|
| [`SubresourceMapping`](#s3dol.subresources.SubresourceMapping)(specs, call, \*, is_absent)  | A `MutableMapping[str, Any]` over a table of sub-resources.                 |

### Exceptions

| [`NotSet`](#s3dol.subresources.NotSet)   | The sub-resource is not configured.   |
|-----------------------------------------------------------|---------------------------------------|

### *exception* s3dol.subresources.NotSet

Bases: [`KeyError`](https://docs.python.org/3/builtins/exceptions.html#KeyError)

The sub-resource is not configured. A `KeyError` for `cfg[name]`; kept
distinct so `in` and iteration never swallow other `KeyError` subclasses
(a missing bucket must not read as “not set”).

### s3dol.subresources.S3_BUCKET_CONFIG *: [tuple](https://docs.python.org/3/builtins/stdtypes.html#tuple)* *= (Subresource(name='lifecycle', get='get_bucket_lifecycle_configuration', put='put_bucket_lifecycle_configuration', put_param='LifecycleConfiguration', delete='delete_bucket_lifecycle', wrap=None, absent=frozenset({'NoSuchLifecycleConfiguration'}), put_extra=('TransitionDefaultMinimumObjectSize',), put_drop=(), to_wire=None, from_wire=None), Subresource(name='cors', get='get_bucket_cors', put='put_bucket_cors', put_param='CORSConfiguration', delete='delete_bucket_cors', wrap=None, absent=frozenset({'NoSuchCORSConfiguration'}), put_extra=(), put_drop=(), to_wire=None, from_wire=None), Subresource(name='policy', get='get_bucket_policy', put='put_bucket_policy', put_param='Policy', delete='delete_bucket_policy', wrap='Policy', absent=frozenset({'NoSuchBucketPolicy'}), put_extra=(), put_drop=(), to_wire=<function \_policy_to_wire>, from_wire=<function \_policy_from_wire>), Subresource(name='encryption', get='get_bucket_encryption', put='put_bucket_encryption', put_param='ServerSideEncryptionConfiguration', delete='delete_bucket_encryption', wrap='ServerSideEncryptionConfiguration', absent=frozenset({'ServerSideEncryptionConfigurationNotFoundError'}), put_extra=(), put_drop=(), to_wire=None, from_wire=None), Subresource(name='tagging', get='get_bucket_tagging', put='put_bucket_tagging', put_param='Tagging', delete='delete_bucket_tagging', wrap=None, absent=frozenset({'NoSuchTagSet'}), put_extra=(), put_drop=(), to_wire=None, from_wire=None), Subresource(name='website', get='get_bucket_website', put='put_bucket_website', put_param='WebsiteConfiguration', delete='delete_bucket_website', wrap=None, absent=frozenset({'NoSuchWebsiteConfiguration'}), put_extra=(), put_drop=(), to_wire=None, from_wire=None), Subresource(name='public_access_block', get='get_public_access_block', put='put_public_access_block', put_param='PublicAccessBlockConfiguration', delete='delete_public_access_block', wrap='PublicAccessBlockConfiguration', absent=frozenset({'NoSuchPublicAccessBlockConfiguration'}), put_extra=(), put_drop=(), to_wire=None, from_wire=None), Subresource(name='ownership_controls', get='get_bucket_ownership_controls', put='put_bucket_ownership_controls', put_param='OwnershipControls', delete='delete_bucket_ownership_controls', wrap='OwnershipControls', absent=frozenset({'OwnershipControlsNotFoundError'}), put_extra=(), put_drop=(), to_wire=None, from_wire=None), Subresource(name='replication', get='get_bucket_replication', put='put_bucket_replication', put_param='ReplicationConfiguration', delete='delete_bucket_replication', wrap='ReplicationConfiguration', absent=frozenset({'ReplicationConfigurationNotFoundError'}), put_extra=(), put_drop=(), to_wire=None, from_wire=None), Subresource(name='object_lock', get='get_object_lock_configuration', put='put_object_lock_configuration', put_param='ObjectLockConfiguration', delete=None, wrap='ObjectLockConfiguration', absent=frozenset({'ObjectLockConfigurationNotFoundError'}), put_extra=(), put_drop=(), to_wire=None, from_wire=None), Subresource(name='versioning', get='get_bucket_versioning', put='put_bucket_versioning', put_param='VersioningConfiguration', delete=None, wrap=None, absent=frozenset(), put_extra=(), put_drop=('MFADelete',), to_wire=None, from_wire=None), Subresource(name='logging', get='get_bucket_logging', put='put_bucket_logging', put_param='BucketLoggingStatus', delete=None, wrap=None, absent=frozenset(), put_extra=(), put_drop=(), to_wire=None, from_wire=None), Subresource(name='accelerate', get='get_bucket_accelerate_configuration', put='put_bucket_accelerate_configuration', put_param='AccelerateConfiguration', delete=None, wrap=None, absent=frozenset(), put_extra=(), put_drop=(), to_wire=None, from_wire=None), Subresource(name='request_payment', get='get_bucket_request_payment', put='put_bucket_request_payment', put_param='RequestPaymentConfiguration', delete=None, wrap=None, absent=frozenset(), put_extra=(), put_drop=(), to_wire=None, from_wire=None), Subresource(name='notification', get='get_bucket_notification_configuration', put='put_bucket_notification_configuration', put_param='NotificationConfiguration', delete=None, wrap=None, absent=frozenset(), put_extra=(), put_drop=(), to_wire=None, from_wire=None))*

The S3 bucket sub-resources reachable through the same `boto3.client('s3')` a
MinIO or R2 user holds (the “endpoint test”); a provider that lacks one answers
`NotImplemented`, which iteration skips.

### *class* s3dol.subresources.Subresource(name, get, put, put_param, delete=None, wrap=None, absent=frozenset(), put_extra=(), put_drop=(), to_wire=None, from_wire=None)

Bases: [`object`](https://docs.python.org/3/builtins/functions.html#object)

One row of the table: how a named sub-resource is read, written, removed.

`get`/`put`/`delete` are boto3 client method names (`delete` is
`None` when the sub-resource cannot be removed, only set to a new value).
`wrap` is the key of the `Get` response that holds the value (`None`:
the whole response). `put_param` is the `Put`’s keyword for it. `absent`
holds the error codes that mean “not set” (a `KeyError`); a sub-resource
with none is always set, and appears in iteration only when non-empty.

### *class* s3dol.subresources.SubresourceMapping(specs, call, `*`, is_absent, guard_write=None, wrap_errors=None)

Bases: [`MutableMapping`](https://docs.python.org/3/library/collections.abc.html#collections.abc.MutableMapping)

A `MutableMapping[str, Any]` over a table of sub-resources.

`call(method, **kwargs)` performs one client call and returns the response
dict; `is_absent(error, spec)` says whether an exception means “this
sub-resource is not set”; `guard_write(operation)` (optional) is called before
any write; `wrap_errors(operation)` (optional) is a context manager around each
call, where a host maps its own error taxonomy.

#### clear()

Delete every removable sub-resource that is set, once each. (The
`MutableMapping` default loops until empty, which never ends for a
row that resets to a default, like encryption on AWS.)

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)
