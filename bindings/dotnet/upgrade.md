# Unreleased

## Full-file checksum metadata

`Metadata.Checksum` returns an optional `(string Algorithm, byte[] Value)`
tuple. `Algorithm` uses the names `crc32c`, `crc64nvme`, `crc64ecma`, `md5`,
`sha1`, and `sha256`. `Value` contains raw digest bytes, with big-endian CRCs.
Use `StatOptions.Checksum = true` to request a checksum from the service.
The tuple is `null` when the service does not report a full-file checksum.

Rebuild and deploy the managed assembly and native library together: the
native metadata payload now includes checksum fields.

## Write stream disposal

Disposing an open `OperatorOutputStream` now throws when completing the write
fails. `Dispose` and `DisposeAsync` previously discarded the error, so a write
could be lost without notice. A failure that an earlier call already reported is
not thrown again. If the `using` block throws and completing the write fails too,
C# keeps only the exception from disposal.

Disposal now aborts a write that failed or was canceled, so that the service can
clean up the unfinished upload. The same applies if another call is still
writing, for example after a timeout. That call then throws
`ObjectDisposedException`. Previously, disposal could commit such a write with
missing or repeated bytes.

Disposal waits for native calls that are still running and for the abort,
including retries by `RetryLayer`. It used to return early after a cancellation,
and the canceled write could then overwrite a new object at the same path. Add a
`TimeoutLayer` to bound the wait.

Disposal does not abort after a failed or canceled `Complete` or `CompleteAsync`
once the service may have committed the object.

A canceled token passed to `WriteAsync`, `FlushAsync`, or `CompleteAsync` ends the
whole write, even if it was canceled before the call. This covers only tokens
that reach the stream. Wrappers and `CopyToAsync` can stop earlier, which leaves
the stream open, so call `Abort` or `AbortAsync` in that case.

A second write that overlaps a running call is rejected and ends the whole write.
Errors after a failure carry the first one as `InnerException`.

## Failed stream reads

After a read fails, reading an `OperatorInputStream` again still retries it. If
the native stream cannot continue, the error now repeats. The stream previously
reported the end of the data, so a truncated read could look complete. A read
that overlaps a pending one is rejected.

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
