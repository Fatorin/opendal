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

using System.Buffers;
using System.Runtime.CompilerServices;
using System.Text;
using OpenDAL.Layer;
using OpenDAL.Options;

namespace OpenDAL.Tests;

public sealed class StreamLifecycleTest
{
    private static CancellationToken CT => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(0)]
    [InlineData(-16)]
    public void OpenWriteStream_NonPositiveBufferSize_ValidatesBeforeNativeCreation(int bufferSize)
    {
        using var op = new Operator("memory");

        // A directory path is rejected by native stream creation with OpenDALException,
        // so receiving ArgumentOutOfRangeException proves bufferSize is validated first.
        Assert.Throws<OpenDALException>(() => op.OpenWriteStream("dir/"));
        Assert.Throws<ArgumentOutOfRangeException>(() => op.OpenWriteStream("dir/", bufferSize: bufferSize));
    }

    [Fact]
    public void UndisposedStreams_GcFinalizationDoesNotCommitIncompleteWritesAndAllowsOperatorDispose()
    {
        using var executor = new Executor(1);
        using var op = new Operator("memory", executor: executor);

        var sourcePayload = new byte[64 * 1024];
        Random.Shared.NextBytes(sourcePayload);
        op.Write("finalizer-read-source", sourcePayload);

        var (inputRef, outputRef) = OpenStreamsWithoutDisposing(op);

        ForceFullCollectionUntilCollected(inputRef, outputRef);

        Assert.False(inputRef.IsAlive);
        Assert.False(outputRef.IsAlive);
        // Finalization must only free the native output stream handle and must
        // never perform blocking I/O or commit uncommitted bytes.
        Assert.False(op.Exists("finalizer-uncommitted-output"));
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static (WeakReference InputRef, WeakReference OutputRef) OpenStreamsWithoutDisposing(Operator op)
    {
        var input = op.OpenReadStream("finalizer-read-source");
        // Pull a chunk into currentChunk and leave the rest unread so finalization
        // must release both the native chunk buffer and the stream handle.
        Assert.NotEqual(-1, input.ReadByte());

        var output = op.OpenWriteStream("finalizer-uncommitted-output");
        output.Write("uncommitted"u8);

        return (new WeakReference(input), new WeakReference(output));
    }

    [Fact]
    public void InputStream_ReadReturnsBufferedBytesBeforeFetchError()
    {
        using var op = new Operator("memory");
        const string path = "read-fetch-error";
        op.Write(path, "0123456789abcdefghij"u8.ToArray());
        using var input = op.OpenReadStream(path, new ReadOptions { Chunk = 10 });

        var buffer = new byte[10];
        Assert.Equal(0, input.Read(buffer, 0, 0));
        Assert.Equal(5, input.Read(buffer, 0, 5));

        op.Delete(path);

        Assert.Equal(5, input.Read(buffer, 0, buffer.Length));
        Assert.Equal("56789"u8.ToArray(), buffer[..5]);
        var error = Assert.Throws<OpenDALException>(() => input.Read(buffer, 0, buffer.Length));
        Assert.Equal(ErrorCode.NotFound, error.Code);
    }

    [Fact]
    public async Task InputStream_ReadAsyncReturnsBufferedBytesBeforeFetchError()
    {
        using var op = new Operator("memory");
        const string path = "read-fetch-error";
        await op.WriteAsync(path, "0123456789abcdefghij"u8.ToArray(), cancellationToken: CT);
        using var input = op.OpenReadStream(path, new ReadOptions { Chunk = 10 });

        var buffer = new byte[10];
        Assert.Equal(0, await input.ReadAsync(buffer, 0, 0, CT));
        Assert.Equal(5, await input.ReadAsync(buffer, 0, 5, CT));

        await op.DeleteAsync(path, cancellationToken: CT);

        Assert.Equal(5, await input.ReadAsync(buffer, 0, buffer.Length, CT));
        Assert.Equal("56789"u8.ToArray(), buffer[..5]);
        var error = await Assert.ThrowsAsync<OpenDALException>(() => input.ReadAsync(buffer, 0, buffer.Length, CT));
        Assert.Equal(ErrorCode.NotFound, error.Code);
    }

    [Theory]
    [InlineData(false, "")]
    [InlineData(false, "data")]
    [InlineData(true, "")]
    [InlineData(true, "data")]
    public async Task InputStream_FailedRequest_IsRetriedByTheNextRead(bool useAsync, string content)
    {
        using var op = new Operator("memory");
        using var input = op.OpenReadStream("target");
        using var received = new MemoryStream();

        var error = await Assert.ThrowsAsync<OpenDALException>(() => CopyAsync(input, received, useAsync));
        Assert.Equal(ErrorCode.NotFound, error.Code);

        op.Write("target", Encoding.ASCII.GetBytes(content));
        await CopyAsync(input, received, useAsync);

        Assert.Equal(content, Encoding.ASCII.GetString(received.ToArray()));
    }

    [Theory]
    [InlineData(false, null)]
    [InlineData(false, 4L)]
    [InlineData(true, null)]
    [InlineData(true, 4L)]
    public async Task InputStream_TruncatedData_KeepsFailingInsteadOfEnding(bool useAsync, long? chunk)
    {
        using var op = new Operator("memory");
        op.Write("short", [1, 2, 3, 4, 5]);
        using var input = op.OpenReadStream("short", new ReadOptions { Length = 100, Chunk = chunk, Concurrent = 2 });

        // A caller that reads on after the error must not take the 5 bytes for
        // the whole range. The copy also has to show the error itself.
        for (var i = 0; i < 3; i++)
        {
            var error = await Assert.ThrowsAsync<OpenDALException>(() => CopyAsync(input, Stream.Null, useAsync));
            Assert.Equal(ErrorCode.Unexpected, error.Code);
        }
    }

    [Fact(Timeout = 60_000)]
    public async Task InputStream_OverlappingReads_WaitForTheirTurnAndLoseNothing()
    {
        // Each reader takes 4-byte records. A chunk holds one of them or several, so the
        // readers compete for whole chunks and also share them.
        const int recordSize = 4;
        using var op = new Operator("memory");
        op.Write("source", Enumerable.Range(0, 2_000).SelectMany(BitConverter.GetBytes).ToArray());
        for (var round = 0; round < 20; round++)
        {
            using var input = op.OpenReadStream("source", new ReadOptions { Chunk = (round % 2 == 0 ? 1 : 6) * recordSize });
            var received = await Task.WhenAll(Enumerable.Range(0, 6).Select(reader => Task.Run(
                async () =>
                {
                    var records = new List<int>();
                    var buffer = new byte[recordSize];
                    while ((reader % 2 == 0 ? input.Read(buffer) : await input.ReadAsync(buffer, CT)) > 0)
                    {
                        records.Add(BitConverter.ToInt32(buffer));
                    }

                    // The end of the data is final.
                    Assert.Equal(0, input.Read(buffer));
                    return records;
                },
                CT)));

            Assert.Equal(Enumerable.Range(0, 2_000), received.SelectMany(records => records).Order());
        }
    }

    [Fact]
    public async Task InputStream_DisposeDuringPendingRead_FailsAllReads()
    {
        using var op = new Operator("memory");
        op.Write("source", [1, 2, 3, 4]);
        using var throttled = op.WithLayer(new ThrottleLayer(bandwidth: 4, burst: 4));

        // This uses up the burst, so the next read stays pending for a second.
        Assert.Equal(4, throttled.Read("source").Length);
        var input = throttled.OpenReadStream("source");
        var pending = input.ReadAsync(new byte[4], 0, 4, CT);
        var waiting = input.ReadAsync(new byte[4], 0, 4, CT);
        using var cts = new CancellationTokenSource();
        var canceled = input.ReadAsync(new byte[4], 0, 4, cts.Token);
        await cts.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => canceled);
        Assert.False(pending.IsCompleted);

        input.Dispose();

        await Assert.ThrowsAsync<ObjectDisposedException>(() => pending);
        await Assert.ThrowsAsync<ObjectDisposedException>(() => waiting);
    }

    [Fact]
    public async Task InputStream_UnwritableDestination_KeepsTheData()
    {
        using var op = new Operator("memory");
        op.Write("source", [1, 2, 3, 4]);
        using var input = op.OpenReadStream("source");
        using var destination = new HookedMemory(beforeCopy: () => throw new NotSupportedException());
        await Assert.ThrowsAsync<NotSupportedException>(() => input.ReadAsync(destination.Memory, CT).AsTask());

        var buffer = new byte[4];
        Assert.Equal(4, await input.ReadAsync(buffer, CT));
        Assert.Equal([1, 2, 3, 4], buffer);
    }

    [Fact]
    public async Task InputStream_ReadBeforeAnotherOneCopies_DoesNotTakeItsChunk()
    {
        using var op = new Operator("memory");
        op.Write("source", [1, 2, 3, 4, 5, 6, 7, 8]);
        using var input = op.OpenReadStream("source", new ReadOptions { Chunk = 4 });
        var other = new byte[4];
        Task<int>? otherRead = null;
        using var destination = new HookedMemory(beforeCopy: () => otherRead = input.ReadAsync(other, CT).AsTask());

        Assert.Equal(4, await input.ReadAsync(destination.Memory, CT));
        Assert.Equal(4, await otherRead!);
        Assert.Equal([1, 2, 3, 4], destination.Buffer);
        Assert.Equal([5, 6, 7, 8], other);
    }

    private static async Task CopyAsync(OperatorInputStream input, Stream destination, bool useAsync)
    {
        if (useAsync)
        {
            await input.CopyToAsync(destination, CT);
        }
        else
        {
            input.CopyTo(destination);
        }
    }

    /// <summary>
    /// Runs code after a read has fetched a chunk, but before it copies the chunk.
    /// </summary>
    private sealed class HookedMemory(Action beforeCopy) : MemoryManager<byte>
    {
        private int accesses;

        public byte[] Buffer { get; } = new byte[4];

        public override Memory<byte> Memory => CreateMemory(Buffer.Length);

        public override Span<byte> GetSpan()
        {
            // A read looks for buffered data twice before it fetches a chunk.
            if (++accesses == 3)
            {
                beforeCopy();
            }

            return Buffer;
        }

        public override MemoryHandle Pin(int elementIndex = 0) => throw new NotSupportedException();

        public override void Unpin()
        {
        }

        protected override void Dispose(bool disposing)
        {
        }
    }

    [Fact]
    public void AsyncState_DisposeCancellationBeforeBind_DoesNotLeakRegistration()
    {
        using var cts = new CancellationTokenSource();
        var weakRef = CreateCompletedThenBoundAsyncState(cts.Token);

        ForceFullCollectionUntilCollected(weakRef);

        Assert.False(weakRef.IsAlive);
        GC.KeepAlive(cts);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference CreateCompletedThenBoundAsyncState(CancellationToken token)
    {
        var state = new AsyncState<int>();
        state.DisposeCancellation();
        state.Completion.TrySetResult(42);
        state.BindCancellation(token);
        return new WeakReference(state);
    }

    [Fact]
    public void AsyncState_ConcurrentBindAndDisposeCancellation_DoesNotLeakRegistrations()
    {
        using var cts = new CancellationTokenSource();
        var refs = RunConcurrentBindAndDisposeRace(cts.Token);

        ForceFullCollectionUntilCollected(refs);

        Assert.All(refs, r => Assert.False(r.IsAlive));
        GC.KeepAlive(cts);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference[] RunConcurrentBindAndDisposeRace(CancellationToken token)
    {
        const int iterations = 1000;
        var refs = new WeakReference[iterations];

        for (var i = 0; i < iterations; i++)
        {
            refs[i] = RunSingleBindAndDisposeRace(token);
        }

        return refs;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference RunSingleBindAndDisposeRace(CancellationToken token)
    {
        var state = new AsyncState<int>();
        using var gate = new ManualResetEventSlim(false);

        var disposeTask = Task.Run(() =>
        {
            gate.Wait();
            state.DisposeCancellation();
            state.Completion.TrySetResult(1);
        });

        var bindTask = Task.Run(() =>
        {
            gate.Wait();
            state.BindCancellation(token);
        });

        gate.Set();
        Task.WaitAll(disposeTask, bindTask);
        return new WeakReference(state);
    }

    [Fact]
    public void AsyncOperations_SharedLongLivedCancellationToken_ReclaimsCompletedTasks()
    {
        using var op = new Operator("memory");
        op.Write("shared-cts-file", "hello"u8.ToArray());
        using var cts = new CancellationTokenSource();

        var taskRefs = RunConcurrentOpsWithSharedToken(op, cts.Token);

        ForceFullCollectionUntilCollected(taskRefs);

        Assert.All(taskRefs, r => Assert.False(r.IsAlive));
        GC.KeepAlive(cts);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference[] RunConcurrentOpsWithSharedToken(Operator op, CancellationToken token)
    {
        const int count = 500;
        var tasks = new Task[count];
        var refs = new WeakReference[count];

        for (var i = 0; i < count; i++)
        {
            var task = (i & 1) == 0
                ? (Task)op.ExistsAsync("shared-cts-file", token)
                : op.ReadAsync("shared-cts-file", cancellationToken: token);
            tasks[i] = task;
            refs[i] = new WeakReference(task);
        }

        Task.WaitAll(tasks);
        return refs;
    }

    [Fact]
    public void OutputStream_FailedFlushBuffered_PoisonsStreamAndDoesNotReplayOnDispose()
    {
        using var baseOp = new Operator("memory");
        using var throttled = baseOp.WithLayer(new ThrottleLayer(bandwidth: 4, burst: 4));

        var output = throttled.OpenWriteStream("failed-flush-sync", bufferSize: 16);
        try
        {
            // 8 bytes exceeds the 4-byte burst, so native write fails with RateLimited.
            output.Write(new byte[8]);
            var ex = Assert.Throws<OpenDALException>(output.Flush);
            Assert.Equal(ErrorCode.RateLimited, ex.Code);

            Assert.False(output.CanWrite);
            Assert.Throws<InvalidOperationException>(() => output.Write(new byte[1]));
            Assert.Throws<InvalidOperationException>(output.Flush);
            Assert.Throws<InvalidOperationException>(output.Complete);
        }
        finally
        {
            output.Dispose();
        }

        Assert.False(baseOp.Exists("failed-flush-sync"));
    }

    [Fact]
    public async Task OutputStream_CanceledCompleteAsync_PoisonsStreamAndDoesNotCommitOnDisposeAsync()
    {
        using var baseOp = new Operator("memory");
        using var throttled = baseOp.WithLayer(new ThrottleLayer(bandwidth: 1, burst: 4));

        var output = throttled.OpenWriteStream("canceled-complete-async", bufferSize: 16);
        try
        {
            // Consume the initial 4-byte burst so the next 4-byte flush waits on the throttle.
            await output.WriteAsync(new byte[4], CT);
            await output.FlushAsync(CT);

            await output.WriteAsync(new byte[4], CT);
            using var cancelCts = CancellationTokenSource.CreateLinkedTokenSource(CT);
            // CompleteAsync submits the buffered flush before returning its pending task.
            var completion = output.CompleteAsync(cancelCts.Token);
            Assert.False(completion.IsCompleted);
            cancelCts.Cancel();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => completion);

            Assert.False(output.CanWrite);
            await Assert.ThrowsAsync<InvalidOperationException>(async () => await output.WriteAsync(new byte[1], CT));
            await Assert.ThrowsAsync<InvalidOperationException>(() => output.CompleteAsync(CT));
        }
        finally
        {
            await output.DisposeAsync();
        }

        Assert.False(await baseOp.ExistsAsync("canceled-complete-async", CT));
    }

    [Fact]
    public async Task OutputStream_FailedCloseAsync_PoisonsStreamAndDoesNotRetryOnDisposeAsync()
    {
        using var op = new Operator("memory");
        const string path = "failed-close-async";
        await op.WriteAsync(path, new byte[16], cancellationToken: CT);

        var output = op.OpenWriteStream(path, new WriteOptions { IfNotExists = true });
        try
        {
            await output.WriteAsync(new byte[32], CT);
            // The memory backend checks IfNotExists on close, so flushing first
            // guarantees CompleteAsync reaches native close_async with an empty buffer.
            await output.FlushAsync(CT);

            var ex = await Assert.ThrowsAsync<OpenDALException>(() => output.CompleteAsync(CT));
            Assert.Equal(ErrorCode.ConditionNotMatch, ex.Code);
            Assert.False(output.CanWrite);
            await Assert.ThrowsAsync<InvalidOperationException>(async () => await output.WriteAsync(new byte[1], CT));
            await Assert.ThrowsAsync<InvalidOperationException>(() => output.FlushAsync(CT));
            await Assert.ThrowsAsync<InvalidOperationException>(() => output.CompleteAsync(CT));

            // Remove the existing object before disposal so a retry of close_async()
            // during DisposeAsync() would visibly recreate the path.
            await op.DeleteAsync(path, cancellationToken: CT);
        }
        finally
        {
            await output.DisposeAsync();
        }

        Assert.False(await op.ExistsAsync(path, CT));
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task OutputStream_AbortRemovesStagedWriteAndDiscardsManagedBuffer(bool useAsync, bool failFlush)
    {
        var root = Directory.CreateTempSubdirectory("opendal-abort-");
        try
        {
            var storage = root.CreateSubdirectory("storage");
            var staging = root.CreateSubdirectory("staging");
            using var op = new Operator("fs", new Dictionary<string, string>
            {
                ["root"] = storage.FullName,
                ["atomic_write_dir"] = staging.FullName,
            });
            const string path = "target.txt";
            var committed = "previous contents"u8.ToArray();
            op.Write(path, committed);
            using var throttled = op.WithLayer(new ThrottleLayer(bandwidth: 4, burst: 4));

            var output = throttled.OpenWriteStream(path, bufferSize: 16);
            try
            {
                output.Write("part"u8);
                output.Flush();
                Assert.Single(staging.EnumerateFiles());

                // This tail exceeds the throttle burst. Abort must discard it without flushing.
                output.Write("discarded"u8);
                if (failFlush)
                {
                    var error = await Assert.ThrowsAsync<OpenDALException>(() => output.FlushAsync(CT));
                    Assert.Equal(ErrorCode.RateLimited, error.Code);
                    Assert.False(output.CanWrite);
                }

                if (useAsync)
                {
                    await output.AbortAsync();
                    await Assert.ThrowsAsync<InvalidOperationException>(output.AbortAsync);
                }
                else
                {
                    output.Abort();
                    Assert.Throws<InvalidOperationException>(output.Abort);
                }

                Assert.False(output.CanWrite);
                Assert.Throws<InvalidOperationException>(() => output.WriteByte(1));
                Assert.Throws<InvalidOperationException>(output.Complete);
                Assert.Empty(staging.EnumerateFiles());
            }
            finally
            {
                if (useAsync)
                {
                    await output.DisposeAsync();
                }
                else
                {
                    output.Dispose();
                }
            }

            Assert.Throws<ObjectDisposedException>(output.Abort);
            Assert.Equal(committed, op.Read(path));
        }
        finally
        {
            root.Delete(recursive: true);
        }
    }

    private static void ForceFullCollectionUntilCollected(params WeakReference[] refs)
    {
        for (var attempt = 0; attempt < 20; attempt++)
        {
            GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, blocking: true, compacting: true);
            GC.WaitForPendingFinalizers();
            GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, blocking: true, compacting: true);

            var anyAlive = false;
            foreach (var r in refs)
            {
                if (r.IsAlive)
                {
                    anyAlive = true;
                    break;
                }
            }

            if (!anyAlive)
            {
                return;
            }

            Thread.Sleep(10);
        }
    }
}
