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
/// <remarks>
/// Disposing an open stream commits the write as <see cref="Complete"/> does and
/// throws if that fails. If a call failed, was canceled, or is still running,
/// disposal instead aborts the write as <see cref="Abort"/> does, and ignores
/// abort errors. It does not abort once the commit has started, because the
/// service may have stored the object.
/// <para>
/// Calls that overlap run one after another. Disposal and <see cref="Abort"/> do not
/// wait for their turn. If an asynchronous call still runs, for example after a
/// timeout, they end the write once that call has stopped. That call and all waiting
/// ones then throw.
/// </para>
/// </remarks>
public sealed class OperatorOutputStream : Stream
{
    internal const int DefaultBufferSize = 16 * 1024; // 16 KiB

    private enum WriteState
    {
        Open,

        // Every call starts in this state and leaves it only on success. Whether a
        // call fails, is canceled, or still runs, disposal aborts the write.
        Incomplete,
        Completed,

        // The commit has started, or an abort failed. Disposal does not abort: the
        // service may have stored the object, and some would then remove it.
        Abandoned,
        Aborting,
        Aborted,
    }

    private readonly OutputStreamHandle handle;
    private readonly byte[] buffer;

    // Lets one call run at a time. Disposal and abort bypass it, so that they can end
    // a write whose caller stopped waiting, for example after a timeout.
    private readonly SemaphoreSlim turn = new(1, 1);

    // Guards the fields below. While the write is incomplete, the buffer belongs to
    // the call that has the turn.
    private readonly object stateLock = new();
    private int buffered;
    private WriteState writeState;
    private bool disposed;
    private Task closing = Task.CompletedTask;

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

    public override bool CanWrite
    {
        get
        {
            lock (stateLock)
            {
                // The write is also incomplete after a failed call, but such a call has
                // given up its turn.
                var running = writeState == WriteState.Incomplete && turn.CurrentCount == 0;
                return !disposed && (writeState == WriteState.Open || running);
            }
        }
    }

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
        if (TryBuffer(source))
        {
            return;
        }

        turn.Wait();
        try
        {
            BeginCall();
            while (!source.IsEmpty)
            {
                if (buffered == buffer.Length)
                {
                    FlushBuffered();
                }

                var take = Math.Min(buffer.Length - buffered, source.Length);
                source[..take].CopyTo(buffer.AsSpan(buffered));
                buffered += take;
                source = source[take..];
            }

            EndCall();
        }
        finally
        {
            turn.Release();
        }
    }

    public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(buffer);
        return WriteAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();
    }

    /// <summary>
    /// Buffers bytes, and pushes them to the native writer when the buffer is full.
    /// </summary>
    /// <param name="source">Bytes to write.</param>
    /// <param name="cancellationToken">Token that cancels the call and with it the whole write.</param>
    /// <exception cref="OperationCanceledException"><paramref name="cancellationToken"/> is canceled.</exception>
    public override async ValueTask WriteAsync(ReadOnlyMemory<byte> source, CancellationToken cancellationToken = default)
    {
        if (!cancellationToken.IsCancellationRequested && TryBuffer(source.Span))
        {
            return;
        }

        await turn.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        try
        {
            BeginCall();
            cancellationToken.ThrowIfCancellationRequested();
            while (!source.IsEmpty)
            {
                if (buffered == buffer.Length)
                {
                    await FlushBufferedAsync(cancellationToken).ConfigureAwait(false);
                }

                var take = Math.Min(buffer.Length - buffered, source.Length);
                source.Span[..take].CopyTo(buffer.AsSpan(buffered));
                buffered += take;
                source = source[take..];
            }

            EndCall();
        }
        finally
        {
            turn.Release();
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
        turn.Wait();
        try
        {
            BeginCall();
            FlushBuffered();
            Operator.ThrowIfErrorAndRelease(NativeMethods.operator_output_stream_flush(handle));
            EndCall();
        }
        finally
        {
            turn.Release();
        }
    }

    /// <inheritdoc cref="Flush" />
    /// <param name="cancellationToken">Token that cancels the call and with it the whole write.</param>
    /// <exception cref="OperationCanceledException"><paramref name="cancellationToken"/> is canceled.</exception>
    public override async Task FlushAsync(CancellationToken cancellationToken)
    {
        await turn.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        try
        {
            BeginCall();
            cancellationToken.ThrowIfCancellationRequested();
            await FlushBufferedAsync(cancellationToken).ConfigureAwait(false);
            Operator.ThrowIfErrorAndRelease(NativeMethods.operator_output_stream_flush(handle));
            EndCall();
        }
        finally
        {
            turn.Release();
        }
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
    /// <exception cref="OpenDALException">Native write or close fails.</exception>
    public void Complete()
    {
        turn.Wait();
        try
        {
            BeginCall();
            CompleteCore();
        }
        finally
        {
            turn.Release();
        }
    }

    /// <inheritdoc cref="Complete" />
    /// <param name="cancellationToken">
    /// Token that cancels the call and with it the whole write. If the commit has
    /// already started, its outcome is unknown.
    /// </param>
    /// <exception cref="OperationCanceledException"><paramref name="cancellationToken"/> is canceled.</exception>
    public async Task CompleteAsync(CancellationToken cancellationToken = default)
    {
        await turn.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        try
        {
            BeginCall();
            await CompleteCoreAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            turn.Release();
        }
    }

    private void CompleteCore()
    {
        FlushBuffered();
        MoveTo(WriteState.Abandoned);
        Operator.ThrowIfErrorAndRelease(NativeMethods.operator_output_stream_close(handle));
        writeState = WriteState.Completed;
    }

    private async Task CompleteCoreAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        await FlushBufferedAsync(cancellationToken).ConfigureAwait(false);
        lock (stateLock)
        {
            ThrowIfInterrupted();

            // A canceled token throws here, before the commit starts.
            closing = Operator.SubmitAsyncOperation(SubmitClose, cancellationToken);
            writeState = WriteState.Abandoned;
        }

        await closing.ConfigureAwait(false);
        writeState = WriteState.Completed;

        OpenDALResult SubmitClose(long context)
        {
            unsafe
            {
                return NativeMethods.operator_output_stream_close_async(handle, &OnStreamWriteCompleted, context);
            }
        }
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
        AbortCore();
    }

    /// <inheritdoc cref="Abort" />
    /// <returns>A task that completes when the backend reports the cleanup result.</returns>
    public async Task AbortAsync()
    {
        BeginAbort();
        await AbortCoreAsync().ConfigureAwait(false);
    }

    private void BeginAbort()
    {
        lock (stateLock)
        {
            ThrowIfTerminated();
            writeState = WriteState.Aborting;
        }
    }

    // The native writer finishes a running call before it aborts.
    private void AbortCore()
    {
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

    private async Task AbortCoreAsync()
    {
        try
        {
            await Operator.SubmitAsyncOperation(SubmitAbort, CancellationToken.None).ConfigureAwait(false);
            writeState = WriteState.Aborted;
        }
        catch
        {
            writeState = WriteState.Abandoned;
            throw;
        }

        OpenDALResult SubmitAbort(long context)
        {
            unsafe
            {
                return NativeMethods.operator_output_stream_abort_async(handle, &OnStreamWriteCompleted, context);
            }
        }
    }

    /// <summary>
    /// Pushes the managed buffer to the native writer without blocking the
    /// calling thread.
    /// </summary>
    private async ValueTask FlushBufferedAsync(CancellationToken cancellationToken)
    {
        if (buffered > 0)
        {
            await Operator.SubmitAsyncOperation(SubmitWrite, cancellationToken).ConfigureAwait(false);
            buffered = 0;
        }

        OpenDALResult SubmitWrite(long context)
        {
            unsafe
            {
                return NativeMethods.operator_output_stream_write_async(
                    handle, buffer, (nuint)buffered, &OnStreamWriteCompleted, context);
            }
        }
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
        if (buffered > 0)
        {
            Operator.ThrowIfErrorAndRelease(
                NativeMethods.operator_output_stream_write(handle, buffer, (nuint)buffered));
            buffered = 0;
        }
    }

    /// <summary>
    /// Buffers bytes that fit if no call is running. This cannot fail halfway, so it
    /// needs no turn and never leaves the write incomplete.
    /// </summary>
    private bool TryBuffer(ReadOnlySpan<byte> source)
    {
        lock (stateLock)
        {
            if (disposed || writeState != WriteState.Open || source.Length > buffer.Length - buffered)
            {
                return false;
            }

            source.CopyTo(buffer.AsSpan(buffered));
            buffered += source.Length;
            return true;
        }
    }

    private void BeginCall()
    {
        lock (stateLock)
        {
            ThrowIfNotWritable();
            writeState = WriteState.Incomplete;
        }
    }

    private void EndCall()
    {
        MoveTo(WriteState.Open);
    }

    private void MoveTo(WriteState next)
    {
        lock (stateLock)
        {
            ThrowIfInterrupted();
            writeState = next;
        }
    }

    /// <summary>
    /// Throws if disposal or an abort ended the write during the current call.
    /// </summary>
    private void ThrowIfInterrupted()
    {
        if (writeState != WriteState.Incomplete)
        {
            throw new ObjectDisposedException(
                GetType().FullName,
                "The stream was disposed or aborted during this call, so the write was discarded.");
        }
    }

    private void ThrowIfNotWritable()
    {
        ThrowIfTerminated();
        if (writeState != WriteState.Open)
        {
            throw new InvalidOperationException(
                "The stream no longer accepts writes after a failed or canceled call.");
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
    /// Commits or aborts the write and releases the stream. See the remarks of
    /// <see cref="OperatorOutputStream"/>.
    /// </summary>
    /// <exception cref="OpenDALException">
    /// Committing the write fails. The stream is released anyway.
    /// </exception>
    protected override void Dispose(bool disposing)
    {
        if (disposing && BeginDispose(out var state))
        {
            try
            {
                if (state == WriteState.Open)
                {
                    CompleteCore();
                }

                // Unlike `Wait`, this does not throw if the close failed. Its caller
                // gets that error.
                Task.WaitAny(closing);
            }
            finally
            {
                try
                {
                    if (state == WriteState.Incomplete || writeState == WriteState.Incomplete)
                    {
                        AbortCore();
                    }
                }
                catch (OpenDALException)
                {
                    // The write error matters more.
                }
                finally
                {
                    handle.Dispose();
                }
            }
        }

        base.Dispose(disposing);
    }

    /// <inheritdoc cref="Dispose(bool)" />
    public override async ValueTask DisposeAsync()
    {
        if (BeginDispose(out var state))
        {
            try
            {
                if (state == WriteState.Open)
                {
                    await CompleteCoreAsync(CancellationToken.None).ConfigureAwait(false);
                }

                await closing.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }
            finally
            {
                try
                {
                    if (state == WriteState.Incomplete || writeState == WriteState.Incomplete)
                    {
                        await AbortCoreAsync().ConfigureAwait(false);
                    }
                }
                catch (OpenDALException)
                {
                    // The write error matters more.
                }
                finally
                {
                    handle.Dispose();
                }
            }
        }

        GC.SuppressFinalize(this);
    }

    /// <param name="state">The state to finish. The write is open or incomplete.</param>
    /// <returns><see langword="false"/> if the stream was already disposed.</returns>
    private bool BeginDispose(out WriteState state)
    {
        lock (stateLock)
        {
            state = writeState;
            if (disposed)
            {
                return false;
            }

            disposed = true;
            writeState = state switch
            {
                WriteState.Open => WriteState.Incomplete,
                WriteState.Incomplete => WriteState.Aborting,
                _ => state,
            };
            return true;
        }
    }
}
