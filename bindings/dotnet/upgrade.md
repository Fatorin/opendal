# Unreleased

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

## Failed stream reads

Reading an `OperatorInputStream` again after an error still retries a request
that the service rejected. If a transfer breaks off and cannot continue, the
error now repeats. The stream previously reported the end of the data, so a
truncated read could look complete. To continue after a broken transfer, add a
`RetryLayer` or set `ReadOptions.Chunk`.

Overlapping reads from several threads now run one after another. They could
previously lose data. Disposing the stream makes a pending read throw
`ObjectDisposedException`.

## Cancellation

Canceling a `CancellationToken` now stops the native operation, including its
retries and any further requests. It used to stop only the `await`, and the
operation went on in the background. A request that is already being sent can
still take effect, so the outcome of a canceled write remains unknown.

`OperationCanceledException.CancellationToken` is now the token that you passed.
After a canceled `ReadAsync`, an `OperatorInputStream` stays usable and the next
read continues at the same position.

## Native Alluxio service removal

The .NET binding removes `OpenDAL.ServiceConfig.AlluxioServiceConfig` and
the `alluxio` scheme. If you use this service, see the
[Alluxio service migration guidance](https://github.com/apache/opendal/blob/main/core/core/src/docs/upgrade.md#native-alluxio-service-removal).
