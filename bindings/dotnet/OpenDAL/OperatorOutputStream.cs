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
        Writing,
        Completing,
        Completed,

        // A write failed, was canceled, or was interrupted by disposal. Disposal
        // aborts the unfinished write.
        Failed,

        // A close or an explicit abort failed or was canceled. Disposal does not
        // abort: the service may have committed the object, and an abort could
        // then remove it.
        Abandoned,
        Aborting,
        Aborted,
    }

    private readonly OutputStreamHandle handle;
    private readonly byte[] buffer;
    private int buffered;

    // Guards the fields below. Disposal can run while a call is still writing, for
    // example after a timeout or from a cancellation callback. Native calls start
    // under this lock, so none can start once disposal has changed the state.
    private readonly object stateLock = new();
    private WriteState writeState;
    private bool disposed;

    // The last native call. It keeps running after its caller stops waiting, for
    // example because of a cancellation. Disposal waits for it, so that the stream
    // cannot write to the path after disposal returns.
    private Task running = Task.CompletedTask;

    // Completes when the first disposal finishes. Later ones wait for it.
    private readonly TaskCompletionSource disposal = new(TaskCreationOptions.RunContinuationsAsynchronously);

    // The first failure. Later errors carry it, since wrappers such as
    // StreamWriter flush again on disposal and would otherwise hide the cause.
    private Exception? failure;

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

    public override bool CanWrite => !disposed && writeState is WriteState.Open or WriteState.Writing;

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
        lock (stateLock)
        {
            // Most small writes only fill the buffer and need no native call.
            if (writeState == WriteState.Open && !disposed && source.Length <= buffer.Length - buffered)
            {
                source.CopyTo(buffer.AsSpan(buffered));
                buffered += source.Length;
                return;
            }
        }

        WriteThroughBuffer(source);
    }

    private void WriteThroughBuffer(ReadOnlySpan<byte> source)
    {
        BeginWrite(hasData: !source.IsEmpty);
        try
        {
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

            EndWrite();
        }
        catch (Exception ex)
        {
            FailWrite(ex);
            throw;
        }
    }

    public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(buffer);
        return WriteAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();
    }

    /// <summary>
    /// Writes bytes to the managed buffer and flushes it to the native writer
    /// when it is full.
    /// </summary>
    /// <param name="source">Bytes to write.</param>
    /// <param name="cancellationToken">
    /// Token that cancels the whole write. The stream then rejects further writes,
    /// and disposal aborts the write instead of completing it.
    /// </param>
    /// <exception cref="OperationCanceledException"><paramref name="cancellationToken"/> is canceled.</exception>
    public override async ValueTask WriteAsync(ReadOnlyMemory<byte> source, CancellationToken cancellationToken = default)
    {
        BeginWrite(hasData: !source.IsEmpty);
        try
        {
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

            EndWrite();
        }
        catch (Exception ex)
        {
            FailWrite(ex);
            throw;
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
        BeginWrite();
        try
        {
            FlushBuffered();
            Run(WriteState.Writing, () => NativeMethods.operator_output_stream_flush(handle));
            EndWrite();
        }
        catch (Exception ex)
        {
            FailWrite(ex);
            throw;
        }
    }

    /// <inheritdoc cref="Flush" />
    /// <param name="cancellationToken">
    /// Token that cancels the whole write. The stream then rejects further writes,
    /// and disposal aborts the write instead of completing it.
    /// </param>
    /// <exception cref="OperationCanceledException"><paramref name="cancellationToken"/> is canceled.</exception>
    public override async Task FlushAsync(CancellationToken cancellationToken)
    {
        BeginWrite();
        try
        {
            cancellationToken.ThrowIfCancellationRequested();
            await FlushBufferedAsync(cancellationToken).ConfigureAwait(false);
            Run(WriteState.Writing, () => NativeMethods.operator_output_stream_flush(handle));
            EndWrite();
        }
        catch (Exception ex)
        {
            FailWrite(ex);
            throw;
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
        BeginWrite();
        CompleteCore();
    }

    /// <inheritdoc cref="Complete" />
    /// <param name="cancellationToken">
    /// Token that cancels the whole write. If it fires while the service commits
    /// the object, the outcome is unknown.
    /// </param>
    /// <exception cref="OperationCanceledException"><paramref name="cancellationToken"/> is canceled.</exception>
    public async Task CompleteAsync(CancellationToken cancellationToken = default)
    {
        BeginWrite();
        await CompleteCoreAsync(cancellationToken).ConfigureAwait(false);
    }

    private void CompleteCore()
    {
        try
        {
            FlushBuffered();
            Run(WriteState.Completing, () => NativeMethods.operator_output_stream_close(handle));
            TryMoveTo(WriteState.Completing, WriteState.Completed);
        }
        catch (Exception ex)
        {
            FailWrite(ex);
            throw;
        }
    }

    private async Task CompleteCoreAsync(CancellationToken cancellationToken)
    {
        try
        {
            cancellationToken.ThrowIfCancellationRequested();
            await FlushBufferedAsync(cancellationToken).ConfigureAwait(false);

            // Past this point a cancellation can no longer prevent the commit.
            cancellationToken.ThrowIfCancellationRequested();
            await RunAsync(WriteState.Completing, context =>
            {
                unsafe
                {
                    return NativeMethods.operator_output_stream_close_async(handle, &OnStreamWriteCompleted, context);
                }
            }, cancellationToken).ConfigureAwait(false);
            TryMoveTo(WriteState.Completing, WriteState.Completed);
        }
        catch (Exception ex)
        {
            FailWrite(ex);
            throw;
        }
    }

    /// <summary>
    /// Discards buffered bytes and asks the backend to clean up the unfinished
    /// write, after waiting for a native write that is still running.
    /// </summary>
    /// <remarks>
    /// Already visible data may remain. After a failed <see cref="Complete"/> the
    /// service may have committed the object, and aborting can remove it on some
    /// services, so check the object first. Abort can be retried after a cleanup
    /// failure. Once abort starts, the stream rejects writes and disposal only
    /// releases the native handle.
    /// </remarks>
    /// <exception cref="ObjectDisposedException">The stream has been disposed.</exception>
    /// <exception cref="InvalidOperationException">The stream was completed, was aborted, or is aborting.</exception>
    /// <exception cref="OpenDALException">Backend cleanup fails.</exception>
    public void Abort()
    {
        TaskCompletionSource done;
        Task previous;
        lock (stateLock)
        {
            ThrowIfTerminated();
            done = StartAbort(out previous);
        }

        AbortCore(done, previous);
    }

    /// <inheritdoc cref="Abort" />
    /// <returns>A task that completes when the backend reports the cleanup result.</returns>
    public async Task AbortAsync()
    {
        TaskCompletionSource done;
        Task previous;
        lock (stateLock)
        {
            ThrowIfTerminated();
            done = StartAbort(out previous);
        }

        await AbortCoreAsync(done, previous).ConfigureAwait(false);
    }

    /// <summary>
    /// Makes an abort the running call, so that disposal waits for all of it.
    /// </summary>
    private TaskCompletionSource StartAbort(out Task previous)
    {
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        lock (stateLock)
        {
            writeState = WriteState.Aborting;
            previous = running;
            running = done.Task;
        }

        return done;
    }

    private void AbortCore(TaskCompletionSource done, Task previous)
    {
        try
        {
            Wait(previous);
            Operator.ThrowIfErrorAndRelease(NativeMethods.operator_output_stream_abort(handle));
            TryMoveTo(WriteState.Aborting, WriteState.Aborted);
        }
        catch (Exception ex)
        {
            failure ??= ex;
            TryMoveTo(WriteState.Aborting, WriteState.Abandoned);
            throw;
        }
        finally
        {
            done.SetResult();
        }
    }

    private async Task AbortCoreAsync(TaskCompletionSource done, Task previous)
    {
        try
        {
            await previous.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            await Operator.SubmitAsyncOperation(context =>
            {
                unsafe
                {
                    return NativeMethods.operator_output_stream_abort_async(handle, &OnStreamWriteCompleted, context);
                }
            }, CancellationToken.None).ConfigureAwait(false);
            TryMoveTo(WriteState.Aborting, WriteState.Aborted);
        }
        catch (Exception ex)
        {
            failure ??= ex;
            TryMoveTo(WriteState.Aborting, WriteState.Abandoned);
            throw;
        }
        finally
        {
            done.SetResult();
        }
    }

    /// <summary>
    /// Pushes the managed buffer to the native writer.
    /// </summary>
    private void FlushBuffered()
    {
        if (buffered > 0)
        {
            Run(WriteState.Writing, () => NativeMethods.operator_output_stream_write(handle, buffer, (nuint)buffered));
            buffered = 0;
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
            await RunAsync(WriteState.Writing, context =>
            {
                unsafe
                {
                    return NativeMethods.operator_output_stream_write_async(
                        handle, buffer, (nuint)buffered, &OnStreamWriteCompleted, context);
                }
            }, cancellationToken).ConfigureAwait(false);
            buffered = 0;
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

    /// <summary>
    /// Claims the stream for one call.
    /// </summary>
    /// <param name="hasData">
    /// Whether rejecting the call loses data. An overlapping write then ends the
    /// whole write, so that no object is committed without that data.
    /// </param>
    private void BeginWrite(bool hasData = false)
    {
        lock (stateLock)
        {
            if (writeState == WriteState.Open && !disposed)
            {
                writeState = WriteState.Writing;
                return;
            }

            ThrowIfTerminated();
            if (writeState is WriteState.Writing or WriteState.Completing)
            {
                var overlap = new InvalidOperationException("Another call is still running on this stream.");
                if (hasData && writeState == WriteState.Writing)
                {
                    FailWrite(overlap);
                }

                throw overlap;
            }

            throw NotOpenException();
        }
    }

    private void EndWrite()
    {
        lock (stateLock)
        {
            ThrowIfInterrupted();
            writeState = WriteState.Open;
        }
    }

    /// <summary>
    /// Runs a native call for the call that claimed the stream.
    /// </summary>
    private void Run(WriteState next, Func<OpenDALResult> call)
    {
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        lock (stateLock)
        {
            ThrowIfInterrupted();
            writeState = next;
            running = done.Task;
        }

        try
        {
            Operator.ThrowIfErrorAndRelease(call());
        }
        finally
        {
            done.SetResult();
        }
    }

    /// <summary>
    /// Runs a native call for the call that claimed the stream. A cancellation
    /// stops waiting for the native call, but does not stop the call itself.
    /// </summary>
    private async Task RunAsync(WriteState next, Func<long, OpenDALResult> submit, CancellationToken cancellationToken)
    {
        Task call;
        lock (stateLock)
        {
            ThrowIfInterrupted();
            call = Operator.SubmitAsyncOperation(submit, CancellationToken.None);
            writeState = next;
            running = call;
        }

        await call.WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    private static void Wait(Task task)
    {
        // Neither line throws if the task failed. The caller of that native call
        // gets its error, unless it stopped waiting.
        Task.WaitAny(task);
        _ = task.Exception;
    }

    private bool TryMoveTo(WriteState current, WriteState next)
    {
        lock (stateLock)
        {
            if (writeState != current)
            {
                return false;
            }

            writeState = next;
            return true;
        }
    }

    /// <summary>
    /// Ends the write after a failed or canceled call.
    /// </summary>
    private void FailWrite(Exception exception)
    {
        lock (stateLock)
        {
            failure ??= exception;
            if (!TryMoveTo(WriteState.Writing, WriteState.Failed))
            {
                TryMoveTo(WriteState.Completing, WriteState.Abandoned);
            }
        }
    }

    /// <summary>
    /// Throws if something else ended the write while the current call was running.
    /// </summary>
    private void ThrowIfInterrupted()
    {
        if (writeState == WriteState.Writing)
        {
            return;
        }

        if (disposed)
        {
            throw new ObjectDisposedException(
                GetType().FullName,
                "The stream was disposed while this call was running, so the write was discarded.");
        }

        ThrowIfTerminated();
        throw NotOpenException();
    }

    private InvalidOperationException NotOpenException()
    {
        return new InvalidOperationException(
            "The stream no longer accepts writes after a cancellation or a failed write, close, or abort.",
            failure);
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
    /// write as <see cref="Complete"/> does. After a failed or canceled write, or
    /// while another call is still writing, disposal instead aborts the write as
    /// <see cref="Abort"/> does.
    /// </summary>
    /// <remarks>
    /// Disposal waits for native calls that are still running, even if they were
    /// canceled, so the stream does not touch the path after disposal returns. Add
    /// a <see cref="Layer.TimeoutLayer"/> to bound that time. Disposal does not
    /// report abort errors, and it does not abort after a failed or canceled close,
    /// since the service may have committed the object.
    /// </remarks>
    /// <exception cref="OpenDALException">
    /// Completing the write fails. The stream is released anyway. A failure that
    /// an earlier call already reported is not thrown again.
    /// </exception>
    protected override void Dispose(bool disposing)
    {
        if (disposing)
        {
            if (!TryBeginDispose(out var complete, out var pending))
            {
                disposal.Task.Wait();
                return;
            }

            try
            {
                Wait(pending);
                if (complete)
                {
                    CompleteCore();
                }
            }
            finally
            {
                if (writeState == WriteState.Failed)
                {
                    try
                    {
                        AbortCore(StartAbort(out var previous), previous);
                    }
                    catch (OpenDALException)
                    {
                        // The caller gets the write error, which matters more.
                    }
                }

                handle.Dispose();
                disposal.SetResult();
            }
        }

        base.Dispose(disposing);
    }

    /// <inheritdoc cref="Dispose(bool)" />
    public override async ValueTask DisposeAsync()
    {
        if (!TryBeginDispose(out var complete, out var pending))
        {
            await disposal.Task.ConfigureAwait(false);
            return;
        }

        try
        {
            await pending.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            if (complete)
            {
                await CompleteCoreAsync(CancellationToken.None).ConfigureAwait(false);
            }
        }
        finally
        {
            if (writeState == WriteState.Failed)
            {
                try
                {
                    await AbortCoreAsync(StartAbort(out var previous), previous).ConfigureAwait(false);
                }
                catch (OpenDALException)
                {
                    // The caller gets the write error, which matters more.
                }
            }

            handle.Dispose();
            disposal.SetResult();
        }

        GC.SuppressFinalize(this);
    }

    /// <summary>
    /// Claims the disposal of the stream and interrupts a call that is writing.
    /// </summary>
    /// <param name="complete">Whether the caller has to complete the write.</param>
    /// <param name="pending">The native call to wait for before anything else.</param>
    /// <returns><see langword="false"/> if another call already disposes the stream.</returns>
    private bool TryBeginDispose(out bool complete, out Task pending)
    {
        lock (stateLock)
        {
            pending = running;
            complete = false;
            if (disposed)
            {
                return false;
            }

            disposed = true;
            complete = TryMoveTo(WriteState.Open, WriteState.Writing);
            if (!complete)
            {
                TryMoveTo(WriteState.Writing, WriteState.Failed);
            }

            return true;
        }
    }
}
