/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using OpenDAL.Interop.Result;

namespace OpenDAL;

internal sealed class OutputStreamHandle : SafeHandle
{
    internal OutputStreamHandle(IntPtr nativeHandle) : base(IntPtr.Zero, true)
    {
        if (nativeHandle == IntPtr.Zero)
        {
            throw new ArgumentException("Native output stream handle must not be zero.", nameof(nativeHandle));
        }

        SetHandle(nativeHandle);
    }

    public override bool IsInvalid => handle == IntPtr.Zero;

    protected override bool ReleaseHandle()
    {
        NativeMethods.operator_output_stream_free(handle);
        return true;
    }
}

/// <summary>
/// Write-only stream over an OpenDAL path.
/// </summary>
public sealed class OperatorOutputStream : Stream
{
    internal const int DefaultBufferSize = 16 * 1024; // 16 KiB

    private enum WriteState
    {
        Open,
        Completed,

        // A native write failed. Disposal aborts the unfinished write.
        WriteFailed,

        // The caller canceled the write, and a native write may still be running.
        // Disposal aborts the unfinished write in the background.
        WriteCanceled,

        // A close or an explicit abort failed or was canceled. Disposal only
        // releases the handle: the service may have committed the object, and an
        // abort could then remove it.
        Abandoned,
        Aborting,
        Aborted,
    }

    private readonly OutputStreamHandle handle;
    private readonly byte[] buffer;
    private WriteState writeState;
    private int buffered;
    private bool disposed;

    internal OperatorOutputStream(OutputStreamHandle handle, byte[] buffer)
    {
        ArgumentNullException.ThrowIfNull(handle);
        if (handle.IsInvalid)
        {
            throw new ArgumentException("Native output stream handle must not be zero.", nameof(handle));
        }

        ArgumentNullException.ThrowIfNull(buffer);
        if (buffer.Length == 0)
        {
            throw new ArgumentOutOfRangeException(nameof(buffer), "Buffer size must be greater than zero.");
        }

        this.handle = handle;
        this.buffer = buffer;
    }

    public override bool CanRead => false;

    public override bool CanSeek => false;

    public override bool CanWrite => !disposed && writeState == WriteState.Open;

    public override long Length => throw new NotSupportedException();

    public override long Position
    {
        get => throw new NotSupportedException();
        set => throw new NotSupportedException();
    }

    public override void Write(byte[] source, int offset, int count)
    {
        ArgumentNullException.ThrowIfNull(source);
        Write(source.AsSpan(offset, count));
    }

    public override void Write(ReadOnlySpan<byte> source)
    {
        ThrowIfNotWritable();
        while (!source.IsEmpty)
        {
            var writable = buffer.Length - buffered;
            if (writable == 0)
            {
                FlushBuffered();
                writable = buffer.Length;
            }

            var take = Math.Min(writable, source.Length);
            source[..take].CopyTo(buffer.AsSpan(buffered));
            buffered += take;
            source = source[take..];
        }
    }

    public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(buffer);
        return WriteAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();
    }

    public override async ValueTask WriteAsync(ReadOnlyMemory<byte> source, CancellationToken cancellationToken = default)
    {
        ThrowIfNotWritable();
        ThrowIfCanceled(cancellationToken);

        while (!source.IsEmpty)
        {
            var writable = buffer.Length - buffered;
            if (writable == 0)
            {
                await FlushBufferedAsync(cancellationToken).ConfigureAwait(false);
                writable = buffer.Length;
            }

            var take = Math.Min(writable, source.Length);
            source.Span[..take].CopyTo(buffer.AsSpan(buffered));
            buffered += take;
            source = source[take..];
        }
    }

    /// <summary>
    /// Pushes buffered bytes to the native writer.
    /// </summary>
    /// <remarks>
    /// This does not persist the content: the backend finalizes the write
    /// only when the stream completes, through <see cref="Complete"/>,
    /// <see cref="CompleteAsync"/>, or disposal.
    /// </remarks>
    public override void Flush()
    {
        ThrowIfNotWritable();
        FlushBuffered();
        var result = NativeMethods.operator_output_stream_flush(handle);
        Operator.ThrowIfErrorAndRelease(result);
    }

    /// <inheritdoc cref="Flush" />
    public override async Task FlushAsync(CancellationToken cancellationToken)
    {
        ThrowIfNotWritable();
        ThrowIfCanceled(cancellationToken);
        await FlushBufferedAsync(cancellationToken).ConfigureAwait(false);
        var result = NativeMethods.operator_output_stream_flush(handle);
        Operator.ThrowIfErrorAndRelease(result);
    }

    /// <summary>
    /// Flushes buffered bytes and finalizes the write, persisting the
    /// content.
    /// </summary>
    /// <remarks>
    /// Prefer completing explicitly over relying on disposal: if this fails, the
    /// stream can still <see cref="Abort"/> to clean up the unfinished write.
    /// After completion the stream rejects further writes and disposal just
    /// releases native resources.
    /// </remarks>
    /// <exception cref="ObjectDisposedException">The stream has been disposed.</exception>
    /// <exception cref="InvalidOperationException">The stream no longer accepts writes.</exception>
    /// <exception cref="OpenDALException">Native close fails.</exception>
    public void Complete()
    {
        ThrowIfNotWritable();
        FlushBuffered();
        try
        {
            var result = NativeMethods.operator_output_stream_close(handle);
            Operator.ThrowIfErrorAndRelease(result);
        }
        catch
        {
            writeState = WriteState.Abandoned;
            throw;
        }

        writeState = WriteState.Completed;
    }

    /// <inheritdoc cref="Complete" />
    /// <param name="cancellationToken">Cancellation token for the managed task.</param>
    public async Task CompleteAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfNotWritable();
        ThrowIfCanceled(cancellationToken);
        await FlushBufferedAsync(cancellationToken).ConfigureAwait(false);

        var context = AsyncStateRegistry.Register<bool>(out var state);
        OpenDALResult submit;
        unsafe
        {
            submit = NativeMethods.operator_output_stream_close_async(
                handle, &OnStreamWriteCompleted, context);
        }

        try
        {
            Operator.ThrowIfErrorAndRelease(submit);
        }
        catch
        {
            AsyncStateRegistry.Unregister(context);
            writeState = WriteState.Abandoned;
            throw;
        }

        state.BindCancellation(cancellationToken);
        try
        {
            await state.Completion.Task.ConfigureAwait(false);
        }
        catch
        {
            writeState = WriteState.Abandoned;
            throw;
        }

        writeState = WriteState.Completed;
    }

    /// <summary>
    /// Discards buffered bytes and asks the backend to clean up the unfinished write.
    /// </summary>
    /// <remarks>
    /// Already visible data may remain. Abort can be retried after a cleanup
    /// failure. Once abort starts, the stream rejects writes and disposal only
    /// releases the native handle.
    /// </remarks>
    /// <exception cref="ObjectDisposedException">The stream has been disposed.</exception>
    /// <exception cref="InvalidOperationException">The stream was completed, was aborted, or is aborting.</exception>
    /// <exception cref="OpenDALException">Backend cleanup fails.</exception>
    public void Abort()
    {
        BeginAbort();
        try
        {
            Operator.ThrowIfErrorAndRelease(NativeMethods.operator_output_stream_abort(handle));
            writeState = WriteState.Aborted;
        }
        catch
        {
            writeState = WriteState.Abandoned;
            throw;
        }
    }

    /// <inheritdoc cref="Abort" />
    /// <returns>A task that completes when the backend reports the cleanup result.</returns>
    public async Task AbortAsync()
    {
        BeginAbort();
        var context = AsyncStateRegistry.Register<bool>(out var state);
        try
        {
            OpenDALResult submit;
            unsafe
            {
                submit = NativeMethods.operator_output_stream_abort_async(
                    handle, &OnStreamWriteCompleted, context);
            }

            Operator.ThrowIfErrorAndRelease(submit);
            await state.Completion.Task.ConfigureAwait(false);
            writeState = WriteState.Aborted;
        }
        catch
        {
            AsyncStateRegistry.Unregister(context);
            writeState = WriteState.Abandoned;
            throw;
        }
    }

    private void BeginAbort()
    {
        ThrowIfTerminated();
        buffered = 0;
        writeState = WriteState.Aborting;
    }

    /// <summary>
    /// Pushes the managed buffer to the native writer without blocking the
    /// calling thread.
    /// </summary>
    private async ValueTask FlushBufferedAsync(CancellationToken cancellationToken)
    {
        if (buffered == 0)
        {
            return;
        }

        var context = AsyncStateRegistry.Register<bool>(out var state);
        OpenDALResult submit;
        unsafe
        {
            submit = NativeMethods.operator_output_stream_write_async(
                handle, buffer, (nuint)buffered, &OnStreamWriteCompleted, context);
        }

        try
        {
            Operator.ThrowIfErrorAndRelease(submit);
        }
        catch
        {
            AsyncStateRegistry.Unregister(context);
            writeState = WriteState.WriteFailed;
            buffered = 0;
            throw;
        }

        state.BindCancellation(cancellationToken);
        try
        {
            await state.Completion.Task.ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            // The submitted bytes already belong to the native writer, so the
            // stream cannot tell what landed. Poison it rather than risk
            // flushing the same bytes twice.
            writeState = ex is OperationCanceledException ? WriteState.WriteCanceled : WriteState.WriteFailed;
            buffered = 0;
            throw;
        }

        buffered = 0;
    }

    /// <summary>
    /// Native callback invoked when an asynchronous stream write finishes.
    /// </summary>
    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static void OnStreamWriteCompleted(long context, OpenDALResult result)
    {
        Operator.CompleteAsyncCallback(context, result);
    }

    public override int Read(byte[] buffer, int offset, int count)
    {
        throw new NotSupportedException();
    }

    public override long Seek(long offset, SeekOrigin origin)
    {
        throw new NotSupportedException();
    }

    public override void SetLength(long value)
    {
        throw new NotSupportedException();
    }

    private void FlushBuffered()
    {
        if (buffered == 0)
        {
            return;
        }

        try
        {
            var result = NativeMethods.operator_output_stream_write(handle, buffer, (nuint)buffered);
            Operator.ThrowIfErrorAndRelease(result);
        }
        catch
        {
            writeState = WriteState.WriteFailed;
            buffered = 0;
            throw;
        }

        buffered = 0;
    }

    private void ThrowIfNotWritable()
    {
        ThrowIfTerminated();
        if (writeState != WriteState.Open)
        {
            throw new InvalidOperationException(
                "The stream no longer accepts writes after a cancellation or a failed flush, close, or abort.");
        }
    }

    /// <summary>
    /// Ends the write if the caller already canceled it. Otherwise disposal would
    /// commit the bytes written so far as a complete object.
    /// </summary>
    private void ThrowIfCanceled(CancellationToken cancellationToken)
    {
        if (cancellationToken.IsCancellationRequested)
        {
            writeState = WriteState.WriteCanceled;
            buffered = 0;
            cancellationToken.ThrowIfCancellationRequested();
        }
    }

    private void ThrowIfTerminated()
    {
        ObjectDisposedException.ThrowIf(disposed || handle.IsInvalid, this);
        switch (writeState)
        {
            case WriteState.Completed:
                throw new InvalidOperationException("The stream was already completed. Open a new write stream for further writes.");
            case WriteState.Aborting:
                throw new InvalidOperationException("An abort is in progress.");
            case WriteState.Aborted:
                throw new InvalidOperationException("The stream was already aborted. Open a new write stream for further writes.");
        }
    }

    /// <summary>
    /// Releases the stream. For an open stream, disposal first completes the
    /// write as <see cref="Complete"/> does. After a failed or canceled write,
    /// disposal asks the backend to clean up the unfinished write.
    /// </summary>
    /// <remarks>
    /// Disposal does not report cleanup errors, and it does not wait for the
    /// cleanup of a canceled write. Call <see cref="Abort"/> to observe the
    /// result. Disposal does not clean up after a failed close, since the service
    /// may have committed the object.
    /// </remarks>
    /// <exception cref="OpenDALException">
    /// Completing the write fails. The stream is released anyway. A failure that
    /// an earlier call already reported is not thrown again.
    /// </exception>
    protected override void Dispose(bool disposing)
    {
        if (!disposed)
        {
            try
            {
                if (disposing && writeState == WriteState.Open)
                {
                    Complete();
                }
            }
            finally
            {
                if (disposing)
                {
                    CleanUpUnfinishedWrite();
                    handle.Dispose();
                }

                buffered = 0;
                disposed = true;
            }
        }

        base.Dispose(disposing);
    }

    private void CleanUpUnfinishedWrite()
    {
        if (writeState == WriteState.WriteFailed)
        {
            try
            {
                Abort();
            }
            catch (OpenDALException)
            {
                // The write error matters to the caller and was already reported.
            }
        }
        else if (writeState == WriteState.WriteCanceled)
        {
            // The abort waits for the pending native write, so do not block on it.
            // No state uses context 0, so the callback only releases the result.
            unsafe
            {
                NativeMethods.operator_output_stream_abort_async(handle, &OnStreamWriteCompleted, 0).Release();
            }

            writeState = WriteState.Aborting;
        }
    }

    /// <inheritdoc cref="Dispose(bool)" />
    public override async ValueTask DisposeAsync()
    {
        try
        {
            if (!disposed && writeState == WriteState.Open)
            {
                await CompleteAsync().ConfigureAwait(false);
            }
        }
        finally
        {
            if (!disposed && writeState == WriteState.WriteFailed)
            {
                try
                {
                    await AbortAsync().ConfigureAwait(false);
                }
                catch (OpenDALException)
                {
                    // The write error matters to the caller and was already reported.
                }
            }

            // The stream is no longer open, so this does not block on I/O.
            Dispose();
            GC.SuppressFinalize(this);
        }
    }
}
