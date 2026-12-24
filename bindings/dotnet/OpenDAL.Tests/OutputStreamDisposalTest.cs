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
using OpenDAL.Layer;
using OpenDAL.Options;

namespace OpenDAL.Tests;

/// <summary>
/// Covers how <see cref="OperatorOutputStream"/> ends a write: which disposals
/// commit, report an error, or abort, and what they wait for.
/// </summary>
public sealed class OutputStreamDisposalTest
{
    private static CancellationToken CT => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Write_AcrossTheBufferBoundary_KeepsEveryByte(bool useAsync)
    {
        using var op = new Operator("memory");
        var content = Enumerable.Range(0, 100).Select(i => (byte)i).ToArray();
        var output = op.OpenWriteStream("target", bufferSize: 16);
        if (useAsync)
        {
            await output.WriteAsync(content.AsMemory(0, 10), CT);
            await output.WriteAsync(content.AsMemory(10), CT);
        }
        else
        {
            output.Write(content, 0, 10);
            output.Write(content, 10, 90);
        }

        await DisposeAsync(output, useAsync);

        Assert.Equal(content, op.Read("target"));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Dispose_ReportsFailedCloseOnce(bool useAsync)
    {
        using var op = new Operator("memory");
        op.Write("target", [1, 2, 3]);

        // The memory backend checks IfNotExists on close, so the write succeeds.
        var output = op.OpenWriteStream("target", new WriteOptions { IfNotExists = true });
        output.Write(new byte[32]);

        var error = await Assert.ThrowsAsync<OpenDALException>(() => DisposeAsync(output, useAsync));

        Assert.Equal(ErrorCode.ConditionNotMatch, error.Code);
        Assert.Equal([1, 2, 3], op.Read("target"));
        output.Dispose();
        await output.DisposeAsync();
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task Dispose_AbortsFailedWrite(bool useAsync, bool failBeforeDispose)
    {
        using var files = new StagedFiles();
        using var throttled = files.Op.WithLayer(new ThrottleLayer(bandwidth: 4, burst: 4));

        var output = throttled.OpenWriteStream(StagedFiles.Path, bufferSize: 16);
        output.Write("part"u8);
        output.Flush();
        Assert.Single(files.Staged);

        // This tail exceeds the throttle burst, so flushing it fails.
        output.Write("too large"u8);
        if (failBeforeDispose)
        {
            Assert.Throws<OpenDALException>(output.Flush);
            await DisposeAsync(output, useAsync);
        }
        else
        {
            var error = await Assert.ThrowsAsync<OpenDALException>(() => DisposeAsync(output, useAsync));
            Assert.Equal(ErrorCode.RateLimited, error.Code);
        }

        files.AssertUnchanged();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Dispose_KeepsWriteErrorWhenAbortFails(bool useAsync)
    {
        var root = Directory.CreateTempSubdirectory("opendal-dispose-");
        try
        {
            // Without a staging directory, the fs service does not support abort.
            using var op = new Operator("fs", new Dictionary<string, string> { ["root"] = root.FullName });
            using var throttled = op.WithLayer(new ThrottleLayer(bandwidth: 4, burst: 4));
            var output = throttled.OpenWriteStream("target", bufferSize: 16);
            output.Write("part"u8);
            output.Flush();
            output.Write("too large"u8);

            var error = await Assert.ThrowsAsync<OpenDALException>(() => DisposeAsync(output, useAsync));

            Assert.Equal(ErrorCode.RateLimited, error.Code);
        }
        finally
        {
            root.Delete(recursive: true);
        }
    }

    [Theory]
    [InlineData(nameof(Stream.WriteAsync))]
    [InlineData(nameof(Stream.FlushAsync))]
    [InlineData(nameof(OperatorOutputStream.CompleteAsync))]
    public async Task CanceledBeforeCall_DisposeDoesNotCommit(string method)
    {
        using var files = new StagedFiles();
        var canceled = new CancellationToken(canceled: true);

        await using (var output = files.Op.OpenWriteStream(StagedFiles.Path))
        {
            await output.WriteAsync("part"u8.ToArray(), CT);
            await output.FlushAsync(CT);

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => method switch
            {
                nameof(Stream.WriteAsync) => output.WriteAsync(new byte[1], canceled).AsTask(),
                nameof(Stream.FlushAsync) => output.FlushAsync(canceled),
                _ => output.CompleteAsync(canceled),
            });
            Assert.False(output.CanWrite);
        }

        files.AssertUnchanged();
    }

    /// <summary>
    /// Ends a stream while the throttle holds a native write for a second. When
    /// that returns, nothing of the write may be left or arrive later.
    /// </summary>
    [Fact]
    public async Task PendingWrite_EndingTheStreamWaitsAndDiscardsTheWrite()
    {
        var cases = new Dictionary<string, Func<OperatorOutputStream, Task>>
        {
            ["dispose during a flush"] = async output =>
            {
                var flush = output.FlushAsync(CT);
                output.Dispose();
                await Assert.ThrowsAsync<ObjectDisposedException>(() => flush);
            },
            ["dispose during a write"] = async output =>
            {
                // This crosses the buffer boundary, so it has to flush first.
                var write = output.WriteAsync(new byte[16], CT).AsTask();
                await output.DisposeAsync();
                await Assert.ThrowsAsync<ObjectDisposedException>(() => write);
            },
            ["dispose during a synchronous write"] = async output =>
            {
                var started = new TaskCompletionSource();
                var write = Task.Run(
                    () =>
                    {
                        started.SetResult();
                        output.Write(new byte[16]);
                    },
                    CT);
                await started.Task;
                await Task.Delay(100, CT);
                await output.DisposeAsync();
                await Assert.ThrowsAsync<ObjectDisposedException>(() => write);
            },
            ["dispose while completing"] = async output =>
            {
                var complete = output.CompleteAsync(CT);
                await output.DisposeAsync();
                await Assert.ThrowsAsync<ObjectDisposedException>(() => complete);
            },
            ["dispose after a timeout"] = async output =>
            {
                var flush = output.FlushAsync(CT);
                await Assert.ThrowsAsync<TimeoutException>(() => flush.WaitAsync(TimeSpan.FromMilliseconds(1), CT));
                await output.DisposeAsync();
                await Assert.ThrowsAsync<ObjectDisposedException>(() => flush);
            },
            ["dispose after a cancellation"] = async output =>
            {
                await CancelFlushAsync(output);
                output.Dispose();
            },
            ["dispose from the cancellation callback"] = async output =>
            {
                using var cts = new CancellationTokenSource();
                cts.Token.Register(output.Dispose);
                var flush = output.FlushAsync(cts.Token);
                var cancel = cts.CancelAsync();

                // The callback already disposes the stream. This waits for it.
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => flush);
                await output.DisposeAsync();
                await cancel;
            },
            ["abort during a flush"] = async output =>
            {
                var flush = output.FlushAsync(CT);
                await output.AbortAsync();
                await Assert.ThrowsAsync<InvalidOperationException>(() => flush);
            },
            ["abort after a cancellation"] = async output =>
            {
                await CancelFlushAsync(output);
                output.Abort();
            },
        };

        await Task.WhenAll(cases.Select(async item =>
        {
            using var files = new StagedFiles();
            using var throttled = files.Op.WithLayer(new ThrottleLayer(bandwidth: 4, burst: 4));
            await using var output = throttled.OpenWriteStream(StagedFiles.Path, bufferSize: 4);
            output.Write("part"u8);
            output.Flush();
            output.Write("more"u8);
            try
            {
                await item.Value(output);
                files.AssertUnchanged();
            }
            catch (Exception ex)
            {
                throw new InvalidOperationException($"Case failed: {item.Key}", ex);
            }
        }));
    }

    [Theory]
    [InlineData(false, 200)]
    [InlineData(false, 500)]
    [InlineData(true, 200)]
    [InlineData(true, 500)]
    public async Task CanceledClose_DisposeWaitsForItAndDoesNotAbort(bool useAsync, int status)
    {
        var closing = new TaskCompletionSource();
        var answer = new TaskCompletionSource();
        using var s3 = new MultipartServer(onComplete: async () =>
        {
            closing.SetResult();
            await answer.Task;
            return status;
        });
        using var op = s3.CreateOperator();
        var output = op.OpenWriteStream("target", bufferSize: MultipartServer.PartSize);
        output.Write(new byte[2 * MultipartServer.PartSize]);

        using var cts = new CancellationTokenSource();
        var complete = output.CompleteAsync(cts.Token);
        await closing.Task.WaitAsync(TimeSpan.FromSeconds(30), CT);
        await cts.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => complete);

        var dispose = Task.Run(() => DisposeAsync(output, useAsync), CT);
        await Task.WhenAny(dispose, Task.Delay(100, CT));
        Assert.False(dispose.IsCompleted, "Disposal returned while the service was still committing.");
        answer.SetResult();
        await dispose;

        // The service may have committed the object, even if it reports an error.
        Assert.Equal(0, s3.Aborts);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task FailedClose_OnlyAnExplicitAbortCleansUp(bool useAsync, bool abort)
    {
        using var s3 = new MultipartServer(onComplete: () => Task.FromResult(403));
        using var op = s3.CreateOperator();
        var output = op.OpenWriteStream("target", bufferSize: MultipartServer.PartSize);
        output.Write(new byte[2 * MultipartServer.PartSize]);
        if (useAsync)
        {
            await Assert.ThrowsAsync<OpenDALException>(() => output.CompleteAsync(CT));
        }
        else
        {
            Assert.Throws<OpenDALException>(output.Complete);
        }

        if (abort)
        {
            await output.AbortAsync();
        }

        await DisposeAsync(output, useAsync);

        Assert.Equal(abort ? 1 : 0, s3.Aborts);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task InterruptedWrite_KeepsTheServiceErrorAndAbortsAfterwards(bool useAsync)
    {
        var uploading = new TaskCompletionSource();
        var answer = new TaskCompletionSource();
        using var s3 = new MultipartServer(onPart: async number =>
        {
            if (number == 1)
            {
                return 200;
            }

            uploading.TrySetResult();
            await answer.Task;
            return 403;
        });
        using var op = s3.CreateOperator();
        var output = op.OpenWriteStream("target", bufferSize: MultipartServer.PartSize);

        // The core uploads a part once it knows that more data follows.
        var write = output.WriteAsync(new byte[4 * MultipartServer.PartSize], CT).AsTask();
        await uploading.Task.WaitAsync(TimeSpan.FromSeconds(30), CT);
        var dispose = Task.Run(() => DisposeAsync(output, useAsync), CT);
        await Task.WhenAny(dispose, Task.Delay(100, CT));
        Assert.False(dispose.IsCompleted, "Disposal returned while a part was still uploading.");
        answer.SetResult();

        var error = await Assert.ThrowsAsync<OpenDALException>(() => write);
        await dispose;

        Assert.Equal(ErrorCode.PermissionDenied, error.Code);
        Assert.Equal("DELETE", s3.Answered.Last().Method);
        Assert.Equal(1, s3.Aborts);
    }

    [Fact]
    public async Task OverlappingWrite_IsRejectedAndEndsTheWrite()
    {
        using var files = new StagedFiles();
        using var throttled = files.Op.WithLayer(new ThrottleLayer(bandwidth: 4, burst: 4));
        await using (var output = throttled.OpenWriteStream(StagedFiles.Path, bufferSize: 4))
        {
            output.Write("part"u8);
            output.Flush();
            output.Write("more"u8);

            // The throttle holds the first write. Committing without the bytes of
            // the second one would leave a hole in the object.
            var first = output.WriteAsync("first"u8.ToArray(), CT).AsTask();
            await Assert.ThrowsAsync<InvalidOperationException>(() => output.WriteAsync("second"u8.ToArray(), CT).AsTask());
            await Assert.ThrowsAsync<InvalidOperationException>(() => first);
        }

        files.AssertUnchanged();
    }

    [Fact]
    public async Task OverlappingFlush_IsRejectedWithoutEndingTheWrite()
    {
        using var op = new Operator("memory");
        using var throttled = op.WithLayer(new ThrottleLayer(bandwidth: 4, burst: 4));
        await using (var output = throttled.OpenWriteStream("target", bufferSize: 4))
        {
            output.Write("part"u8);
            output.Flush();
            output.Write("tail"u8);

            var flush = output.FlushAsync(CT);
            Assert.Throws<InvalidOperationException>(output.Flush);
            await flush;
        }

        Assert.Equal("parttail"u8.ToArray(), op.Read("target"));
    }

    [Fact]
    public async Task UnreadableSource_EndsTheWriteWithItsError()
    {
        using var op = new Operator("memory");
        await using (var output = op.OpenWriteStream("target"))
        {
            await output.WriteAsync("part"u8.ToArray(), CT);
            using var memory = new FailingMemory();
            await Assert.ThrowsAsync<NotSupportedException>(() => output.WriteAsync(memory.Memory, CT).AsTask());

            var error = await Assert.ThrowsAsync<InvalidOperationException>(() => output.CompleteAsync(CT));
            Assert.IsType<NotSupportedException>(error.InnerException);
        }

        Assert.False(op.Exists("target"));
    }

    [Fact]
    public async Task ConcurrentCompleteAndDispose_CommitsOnceOrReportsTheLoss()
    {
        using var op = new Operator("memory");
        for (var i = 0; i < 200; i++)
        {
            var path = $"race-{i}";
            var output = op.OpenWriteStream(path);
            output.Write("once"u8);

            var complete = output.CompleteAsync(CT);
            await Task.WhenAll(Task.Run(output.Dispose, CT), output.DisposeAsync().AsTask());

            try
            {
                await complete;
                Assert.Equal("once"u8.ToArray(), op.Read(path));
            }
            catch (ObjectDisposedException)
            {
                Assert.False(op.Exists(path));
            }
        }
    }

    [Fact]
    public async Task SecondDispose_WaitsForTheFirst()
    {
        using var op = new Operator("memory");
        using var throttled = op.WithLayer(new ThrottleLayer(bandwidth: 4, burst: 4));
        var output = throttled.OpenWriteStream("target", bufferSize: 16);
        output.Write("part"u8);
        output.Flush();
        output.Write("tail"u8);

        // The burst is used up, so completing the write takes a second.
        var dispose = output.DisposeAsync();
        Assert.False(dispose.IsCompleted);
        output.Dispose();

        Assert.Equal("parttail"u8.ToArray(), op.Read("target"));
        await dispose;
    }

    [Fact]
    public void FailedWrite_LaterErrorsCarryTheCause()
    {
        using var op = new Operator("memory");
        using var throttled = op.WithLayer(new ThrottleLayer(bandwidth: 4, burst: 4));
        var writer = new StreamWriter(throttled.OpenWriteStream("target", bufferSize: 16));
        writer.Write("too large");
        Assert.Throws<OpenDALException>(writer.Flush);

        // StreamWriter flushes the stream again when disposed.
        var error = Assert.Throws<InvalidOperationException>(writer.Dispose);

        Assert.Equal(ErrorCode.RateLimited, Assert.IsType<OpenDALException>(error.InnerException).Code);
    }

    [Fact]
    public void FailedAbort_DoesNotReplaceTheCause()
    {
        var root = Directory.CreateTempSubdirectory("opendal-abort-");
        try
        {
            // Without a staging directory, the fs service does not support abort.
            using var op = new Operator("fs", new Dictionary<string, string> { ["root"] = root.FullName });
            using var throttled = op.WithLayer(new ThrottleLayer(bandwidth: 4, burst: 4));
            using var output = throttled.OpenWriteStream("target", bufferSize: 16);
            output.Write("part"u8);
            output.Flush();
            output.Write("too large"u8);
            var failure = Assert.Throws<OpenDALException>(output.Flush);
            Assert.Throws<OpenDALException>(output.Abort);

            Assert.Same(failure, Assert.Throws<InvalidOperationException>(output.Flush).InnerException);
        }
        finally
        {
            root.Delete(recursive: true);
        }
    }

    private static async Task DisposeAsync(OperatorOutputStream output, bool useAsync)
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

    private static async Task CancelFlushAsync(OperatorOutputStream output)
    {
        using var cts = new CancellationTokenSource();
        var flush = output.FlushAsync(cts.Token);
        await cts.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => flush);
    }

    /// <summary>
    /// A file system operator that stages writes in a visible directory, with
    /// one committed file.
    /// </summary>
    private sealed class StagedFiles : IDisposable
    {
        public const string Path = "target.txt";

        private static readonly byte[] Committed = "previous contents"u8.ToArray();

        private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("opendal-staged-");
        private readonly DirectoryInfo staging;

        public StagedFiles()
        {
            staging = root.CreateSubdirectory("staging");
            Op = new Operator("fs", new Dictionary<string, string>
            {
                ["root"] = root.CreateSubdirectory("storage").FullName,
                ["atomic_write_dir"] = staging.FullName,
            });
            Op.Write(Path, Committed);
        }

        public Operator Op { get; }

        public IEnumerable<FileInfo> Staged => staging.EnumerateFiles();

        public void AssertUnchanged()
        {
            Assert.Empty(Staged);
            Assert.Equal(Committed, Op.Read(Path));
        }

        public void Dispose()
        {
            Op.Dispose();
            root.Delete(recursive: true);
        }
    }

    /// <summary>
    /// Answers the S3 multipart requests with the given status codes.
    /// </summary>
    private sealed class MultipartServer(Func<int, Task<int>>? onPart = null, Func<Task<int>>? onComplete = null) : IDisposable
    {
        // S3 parts have at least 5 MiB, so the core buffers smaller writes.
        public const int PartSize = 5 * 1024 * 1024;

        private readonly LoopbackServer server = new(async request =>
        {
            var query = request.Target.Split('?').Last();
            switch (request.Method)
            {
                case "POST" when query.StartsWith("uploads"):
                    return new(200, "<InitiateMultipartUploadResult><UploadId>id</UploadId></InitiateMultipartUploadResult>");
                case "PUT":
                    var number = int.Parse(query.Split('&').Single(item => item.StartsWith("partNumber=")).Split('=')[1]);
                    return new(onPart is null ? 200 : await onPart(number), "", ("ETag", "\"etag\""));
                case "POST":
                    return new(
                        onComplete is null ? 200 : await onComplete(),
                        "<CompleteMultipartUploadResult><ETag>\"etag\"</ETag></CompleteMultipartUploadResult>");
                default:
                    return new(204);
            }
        });

        public IEnumerable<LoopbackServer.Request> Answered => server.Answered;

        public int Aborts => server.Answered.Count(request => request.Method == "DELETE");

        public Operator CreateOperator() => new("s3", new Dictionary<string, string>
        {
            ["bucket"] = "bucket",
            ["endpoint"] = server.Endpoint,
            ["region"] = "us-east-1",
            ["access_key_id"] = "id",
            ["secret_access_key"] = "secret",
            ["disable_config_load"] = "true",
        });

        public void Dispose() => server.Dispose();
    }

    private sealed class FailingMemory : MemoryManager<byte>
    {
        public override Memory<byte> Memory => CreateMemory(16);

        public override Span<byte> GetSpan() => throw new NotSupportedException();

        public override MemoryHandle Pin(int elementIndex = 0) => throw new NotSupportedException();

        public override void Unpin()
        {
        }

        protected override void Dispose(bool disposing)
        {
        }
    }
}
