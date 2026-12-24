# Unreleased

## Native panics

A panic in native code now throws `OpenDALPanicException`, a subclass of
`OpenDALException` whose `Code` is `ErrorCode.Unexpected`. Release builds
previously terminated the process. A stream that hits a panic rejects further
reads and writes, and disposing it does not commit the write.

If you catch this exception, dispose the operator and its streams and create new
ones. Check the state of storage before retrying, since the failed operation may
have already made changes.

## Write stream disposal

Disposing an open `OperatorOutputStream` now throws when completing the write
fails. `Dispose` and `DisposeAsync` previously discarded the error, so a write
could be lost without notice. A failure that `Write`, `Flush`, or `Complete`
already reported is not thrown again.

Handle `OpenDALException` around the `using` block, or call `Complete` or
`CompleteAsync` before disposal. To discard an unfinished write, call `Abort` or
`AbortAsync`.

After a failed or canceled write, disposal now also asks the service to clean up
the unfinished upload. It sends no such request after a failed `Complete` or
`CompleteAsync`, because the service may have committed the object. Call `Abort`
or `AbortAsync` to clean up in that case.

Passing an already canceled token to `WriteAsync`, `FlushAsync`, or
`CompleteAsync` now cancels the whole write. The stream rejects further writes,
and disposal no longer commits the bytes written so far.

## Full-file checksum metadata

`Metadata.Checksum` returns an optional `(string Algorithm, byte[] Value)`
tuple. `Algorithm` uses the names `crc32c`, `crc64nvme`, `crc64ecma`, `md5`,
`sha1`, and `sha256`. `Value` contains raw digest bytes, with big-endian CRCs.
Use `StatOptions.Checksum = true` to request a checksum from the service.
The tuple is `null` when the service does not report a full-file checksum.

Rebuild and deploy the managed assembly and native library together: the
native metadata payload now includes checksum fields.

## Capabilities and storage hints

Read `op.Info.Hints.Shared` in place of `op.Info.Capability.Shared`.
`Hints` also reports `FileAndDirCoexist` and `DirStat`. Capability limits
remain `ulong?` and preserve their full unsigned range on all targets.

Pass best-effort options such as presentation headers, response overrides,
and page-size hints directly. Their capability flags have been removed. A
write with `UserMetadata`, including an empty dictionary, requires
`WriteWithUserMetadata`.

## Replacing metadata during copy

Use `CopyOptions.ReplaceMetadata = true` with `Copy` or `CopyAsync` to replace
the entire metadata set. Leave the metadata options unset to clear the copied
metadata. Check `Capability.CopyWithReplaceMetadata` and, when supplying a
user metadata map, `Capability.CopyWithUserMetadata`. `ContentType` and
`ContentLanguage` are best effort. Stat the destination to verify their values.

## Operation options

`Operator.Copy` and `Operator.CopyAsync` now take an optional `CopyOptions`
argument. `Operator.Rename` and `Operator.RenameAsync` take an optional
`RenameOptions` argument. Rebuild callers against the updated binding.

On the async methods, the new argument comes before the cancellation token.
Use the `cancellationToken` named argument in calls that previously supplied
the token as the third argument.

```diff
-await op.CopyAsync(source, destination, ct);
-await op.RenameAsync(source, destination, ct);
+await op.CopyAsync(source, destination, cancellationToken: ct);
+await op.RenameAsync(source, destination, cancellationToken: ct);
```

`IOptions` is now internal, and `NativeOptionsHandle` and
`BuildNativeOptionsHandle()` have been removed. Pass the public classes in
`OpenDAL.Options` directly to operator methods without building native handles.

## Throttled reads

With `ThrottleLayer`, exact range requests from a chunked `Read` or
`ReadAsync` acquire quota before dispatch. A request larger than `Burst`
fails with `ErrorCode.RateLimited`. Set `ReadOptions.Chunk` to at most `Burst`
bytes or increase `Burst`.

For sequential reads, leave `ReadOptions.Chunk` unset. The layer acquires
quota as it delivers bytes and can stream ranges larger than `Burst`.
See the [core throttle migration](https://github.com/apache/opendal/blob/main/core/core/src/docs/upgrade.md#throttlelayer-read-admission).

## Native Alluxio service removal

The .NET binding removes `OpenDAL.ServiceConfig.AlluxioServiceConfig` and
the `alluxio` scheme. If you use this service, see the
[Alluxio service migration guidance](https://github.com/apache/opendal/blob/main/core/core/src/docs/upgrade.md#native-alluxio-service-removal).
