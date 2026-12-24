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

using System.Runtime.InteropServices;
using OpenDAL.Interop.Result;

namespace OpenDAL;

internal sealed class InputStreamHandle : SafeHandle
{
    internal InputStreamHandle(IntPtr nativeHandle) : base(IntPtr.Zero, true)
    {
        if (nativeHandle == IntPtr.Zero)
        {
            throw new ArgumentException("Native input stream handle must not be zero.", nameof(nativeHandle));
        }

        SetHandle(nativeHandle);
    }

    public override bool IsInvalid => handle == IntPtr.Zero;

    protected override bool ReleaseHandle()
    {
        NativeMethods.operator_input_stream_free(handle);
        return true;
    }
}

/// <summary>
/// Read-only stream over an OpenDAL path.
/// Reads can return fewer bytes than requested at a chunk boundary.
/// </summary>
/// <remarks>
/// Reads that overlap run one after another. Disposal does not wait for its turn: a
/// read that is still pending then throws.
/// </remarks>
public sealed class OperatorInputStream : Stream
{
    private readonly InputStreamHandle handle;

    // Lets one read run at a time. Otherwise, a read could replace the chunk that
    // another one has just fetched.
    private readonly SemaphoreSlim turn = new(1, 1);

    // Guards the fields below. Disposal can run while a read is pending, for example
    // after a timeout, and it frees the current chunk.
    private readonly object stateLock = new();
    private bool disposed;

    // Current native chunk. Keeping the native handle instead of a managed
    // copy lets Read copy each byte exactly once, straight into the caller's
    // destination. Released once fully consumed, on EOF, or on dispose.
    private OpenDALReadResult? currentChunk;
    private nuint chunkOffset;

    internal OperatorInputStream(InputStreamHandle handle)
    {
        ArgumentNullException.ThrowIfNull(handle);
        if (handle.IsInvalid)
        {
            throw new ArgumentException("Native input stream handle must not be zero.", nameof(handle));
        }

        this.handle = handle;
    }

    ~OperatorInputStream()
    {
        Dispose(false);
    }

    public override bool CanRead => !disposed;

    public override bool CanSeek => false;

    public override bool CanWrite => false;

    public override long Length => throw new NotSupportedException();

    public override long Position
    {
        get => throw new NotSupportedException();
        set => throw new NotSupportedException();
    }

    public override int Read(byte[] buffer, int offset, int count)
    {
        ArgumentNullException.ThrowIfNull(buffer);
        return Read(buffer.AsSpan(offset, count));
    }

    public override int Read(Span<byte> destination)
    {
        if (TryReadBuffered(destination, out var copied))
        {
            return copied;
        }

        turn.Wait();
        try
        {
            copied = ReadCurrentChunk(destination);
            if (copied == 0)
            {
                AcceptChunk(NativeMethods.operator_input_stream_read_next(handle));
                copied = ReadCurrentChunk(destination);
            }

            return copied;
        }
        finally
        {
            turn.Release();
        }
    }

    public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(buffer);
        return ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();
    }

    public override async ValueTask<int> ReadAsync(Memory<byte> destination, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (TryReadBuffered(destination.Span, out var copied))
        {
            return copied;
        }

        await turn.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            copied = ReadCurrentChunk(destination.Span);
            if (copied == 0)
            {
                AcceptChunk(await FetchNextChunkAsync(cancellationToken).ConfigureAwait(false));
                copied = ReadCurrentChunk(destination.Span);
            }

            return copied;
        }
        finally
        {
            turn.Release();
        }
    }

    /// <summary>
    /// Awaits the next chunk from the native async read path.
    /// </summary>
    /// <remarks>
    /// On success the returned result still owns its native buffer; the caller
    /// takes that ownership through <see cref="AcceptChunk"/>. A canceled read
    /// leaves the native position unchanged, so the next one continues there.
    /// </remarks>
    private Task<OpenDALReadResult> FetchNextChunkAsync(CancellationToken cancellationToken)
    {
        return Operator.SubmitAsyncOperation<OpenDALReadResult>(SubmitReadNext, cancellationToken);

        OpenDALResult SubmitReadNext(long context)
        {
            unsafe
            {
                return NativeMethods.operator_input_stream_read_next_async(
                    handle, &Operator.OnReadResultRetained, context);
            }
        }
    }

    /// <summary>
    /// Takes ownership of a fetched chunk. An empty result at the end of the data
    /// leaves the stream without a current chunk.
    /// </summary>
    private void AcceptChunk(OpenDALReadResult next)
    {
        var error = next.GetError();
        if (error.IsError)
        {
            var exception = new OpenDALException(error);
            next.Release();
            throw exception;
        }

        if (next.Buffer.Handle == IntPtr.Zero || next.Buffer.Len == 0)
        {
            next.Release();
            return;
        }

        lock (stateLock)
        {
            if (disposed)
            {
                // Nothing would release a chunk stored after disposal.
                next.Release();
                throw new ObjectDisposedException(GetType().FullName);
            }

            currentChunk = next;
            chunkOffset = 0;
        }
    }

    /// <summary>
    /// Reads from the current chunk if no read is running, which needs no turn.
    /// </summary>
    private bool TryReadBuffered(Span<byte> destination, out int copied)
    {
        lock (stateLock)
        {
            ThrowIfDisposed();
            copied = turn.CurrentCount > 0 ? CopyFromCurrentChunk(destination) : 0;
            return copied > 0 || destination.IsEmpty;
        }
    }

    private int ReadCurrentChunk(Span<byte> destination)
    {
        lock (stateLock)
        {
            ThrowIfDisposed();
            return CopyFromCurrentChunk(destination);
        }
    }

    /// <returns>The number of bytes copied, or 0 without a current chunk.</returns>
    private int CopyFromCurrentChunk(Span<byte> destination)
    {
        if (currentChunk is not { } chunk)
        {
            return 0;
        }

        var copied = chunk.Buffer.CopyTo(chunkOffset, destination);
        chunkOffset += (nuint)copied;
        if (chunkOffset >= chunk.Buffer.Len)
        {
            ReleaseCurrentChunk();
        }

        return copied;
    }

    private void ReleaseCurrentChunk()
    {
        if (currentChunk is { } chunk)
        {
            chunk.Release();
            currentChunk = null;
            chunkOffset = 0;
        }
    }

    public override void Flush()
    {
    }

    public override Task FlushAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return Task.CompletedTask;
    }

    public override long Seek(long offset, SeekOrigin origin)
    {
        throw new NotSupportedException();
    }

    public override void SetLength(long value)
    {
        throw new NotSupportedException();
    }

    public override void Write(byte[] buffer, int offset, int count)
    {
        throw new NotSupportedException();
    }

    private void ThrowIfDisposed()
    {
        ObjectDisposedException.ThrowIf(disposed || handle.IsInvalid, this);
    }

    protected override void Dispose(bool disposing)
    {
        lock (stateLock)
        {
            if (!disposed)
            {
                disposed = true;
                ReleaseCurrentChunk();
                if (disposing)
                {
                    handle.Dispose();
                }
            }
        }

        base.Dispose(disposing);
    }
}
