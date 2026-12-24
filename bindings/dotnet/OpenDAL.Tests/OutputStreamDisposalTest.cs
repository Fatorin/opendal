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

using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Text;
using OpenDAL.Layer;
using OpenDAL.Options;

namespace OpenDAL.Tests;

/// <summary>
/// Covers how disposing an <see cref="OperatorOutputStream"/> ends the write.
/// </summary>
public sealed class OutputStreamDisposalTest
{
    private const int TestTimeout = 60_000;

    private static CancellationToken CT => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Dispose_CommitsEveryByte(bool useAsync)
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
    public async Task Dispose_ReportsFailedCommitOnce(bool useAsync)
    {
        using var files = new StagedFiles();

        // The fs service checks IfNotExists when it commits.
        var output = files.Op.OpenWriteStream(StagedFiles.Path, new WriteOptions { IfNotExists = true });
        output.Write("new contents"u8);

        var error = await Assert.ThrowsAsync<OpenDALException>(() => DisposeAsync(output, useAsync));
        Assert.Equal(ErrorCode.ConditionNotMatch, error.Code);
        await DisposeAsync(output, useAsync);

        files.AssertUnchanged();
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
            Assert.Throws<OpenDALException>(() => output.Write(new byte[16]));
            await DisposeAsync(output, useAsync);
        }
        else
        {
            await Assert.ThrowsAsync<OpenDALException>(() => DisposeAsync(output, useAsync));
        }

        files.AssertUnchanged();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Dispose_ReportsTheWriteErrorWhenAbortFailsToo(bool useAsync)
    {
        // Without a staging directory, the fs service does not support abort.
        using var files = new StagedFiles(staged: false);
        using var throttled = files.Op.WithLayer(new ThrottleLayer(bandwidth: 4, burst: 4));
        var output = throttled.OpenWriteStream("other", bufferSize: 16);
        output.Write("part"u8);
        output.Flush();
        output.Write("too large"u8);

        var error = await Assert.ThrowsAsync<OpenDALException>(() => DisposeAsync(output, useAsync));

        Assert.Equal(ErrorCode.RateLimited, error.Code);
    }

    [Theory]
    [InlineData(nameof(Stream.WriteAsync))]
    [InlineData(nameof(Stream.FlushAsync))]
    [InlineData(nameof(OperatorOutputStream.CompleteAsync))]
    public async Task Dispose_AbortsWriteCanceledBeforeTheCall(string method)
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
        }

        files.AssertUnchanged();
    }

    /// <summary>
    /// Disposes the stream while the throttle holds a native write for a second, as
    /// after a timeout. The write must not be committed, now or later.
    /// </summary>
    [Theory]
    [InlineData(nameof(Stream.WriteAsync), false)]
    [InlineData(nameof(Stream.FlushAsync), true)]
    [InlineData(nameof(OperatorOutputStream.CompleteAsync), true)]
    public async Task Dispose_AbortsWriteThatIsStillRunning(string method, bool useAsync)
    {
        using var files = new StagedFiles();
        using var throttled = files.Op.WithLayer(new ThrottleLayer(bandwidth: 4, burst: 4));
        var output = throttled.OpenWriteStream(StagedFiles.Path, bufferSize: 4);
        output.Write("part"u8);
        output.Flush();
        output.Write("more"u8);

        // The buffer is full, so each of these calls has to flush it first.
        var running = method switch
        {
            nameof(Stream.WriteAsync) => output.WriteAsync("tail"u8.ToArray(), CT).AsTask(),
            nameof(Stream.FlushAsync) => output.FlushAsync(CT),
            _ => output.CompleteAsync(CT),
        };
        var waiting = output.WriteAsync("last"u8.ToArray(), CT).AsTask();
        Assert.False(running.IsCompleted);
        Assert.True(output.CanWrite);
        await DisposeAsync(output, useAsync);

        files.AssertUnchanged();
        await Assert.ThrowsAnyAsync<Exception>(() => running);
        await Assert.ThrowsAsync<ObjectDisposedException>(() => waiting);
        files.AssertUnchanged();
    }

    [Theory(Timeout = TestTimeout)]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task Dispose_WaitsForCommitAndDoesNotAbortIt(bool useAsync, bool failBeforeDispose)
    {
        const int partSize = 5 * 1024 * 1024;
        using var server = new MultipartServer();
        using var op = new Operator("s3", new Dictionary<string, string>
        {
            ["bucket"] = "bucket",
            ["endpoint"] = server.Endpoint,
            ["region"] = "us-east-1",
            ["access_key_id"] = "id",
            ["secret_access_key"] = "secret",
            ["disable_config_load"] = "true",
        });
        var output = op.OpenWriteStream("target", bufferSize: partSize);
        await output.WriteAsync(new byte[2 * partSize], CT);
        if (failBeforeDispose)
        {
            server.FailCommit();
            await Assert.ThrowsAsync<OpenDALException>(() => useAsync ? output.CompleteAsync(CT) : Task.Run(output.Complete, CT));
            await DisposeAsync(output, useAsync);
        }
        else
        {
            var complete = output.CompleteAsync(CT);
            await await Task.WhenAny(server.Committing, complete);

            var dispose = Task.Run(() => DisposeAsync(output, useAsync), CT);
            await Task.WhenAny(dispose, Task.Delay(100, CT));
            Assert.False(dispose.IsCompleted, "Disposal returned while the service was still committing.");
            server.FailCommit();
            await dispose;
            await Assert.ThrowsAsync<OpenDALException>(() => complete);
        }

        // The service may have stored the object despite the error. An abort, which
        // sends DELETE, could then remove it.
        Assert.Equal(["POST", "PUT", "PUT", "POST"], server.Requests);
    }

    [Fact]
    public async Task ConcurrentCompleteAndDispose_CommitsOnceOrReportsTheLoss()
    {
        using var op = new Operator("memory");
        for (var i = 0; i < 500; i++)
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
            catch (Exception ex) when (ex is ObjectDisposedException or OpenDALException)
            {
                Assert.False(op.Exists(path));
            }
        }
    }

    [Fact(Timeout = TestTimeout)]
    public async Task OverlappingCalls_WaitForTheirTurnAndKeepEveryByte()
    {
        const int recordSize = 10, recordsPerWriter = 1000, writers = 6;
        using var op = new Operator("memory");
        for (var round = 0; round < 10; round++)
        {
            await using var output = op.OpenWriteStream("target", bufferSize: 64);
            await Task.WhenAll(Enumerable.Range(0, writers).Select(writer => Task.Run(
                async () =>
                {
                    var record = Enumerable.Repeat((byte)writer, recordSize).ToArray();
                    for (var i = 0; i < recordsPerWriter; i++)
                    {
                        // Synchronous and asynchronous calls share one queue.
                        if (writer % 2 == 0)
                        {
                            output.Write(record);
                        }
                        else
                        {
                            await output.WriteAsync(record, CT);
                        }
                    }
                },
                CT)));
            await output.CompleteAsync(CT);

            var records = op.Read("target").Chunk(recordSize).ToArray();
            Assert.All(records, record => Assert.Single(record.Distinct()));
            Assert.All(records.GroupBy(record => record[0]), group => Assert.Equal(recordsPerWriter, group.Count()));
            Assert.Equal(writers * recordsPerWriter, records.Length);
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

    /// <summary>
    /// Accepts an S3 multipart upload, and holds its commit until the test fails it.
    /// </summary>
    private sealed class MultipartServer : IDisposable
    {
        private readonly TcpListener listener = new(IPAddress.Loopback, 0);
        private readonly TaskCompletionSource committing = new();
        private readonly TaskCompletionSource failed = new();

        public MultipartServer()
        {
            listener.Start();
            _ = AcceptAsync();
        }

        public string Endpoint => $"http://127.0.0.1:{((IPEndPoint)listener.LocalEndpoint).Port}";

        public Task Committing => committing.Task;

        public ConcurrentQueue<string> Requests { get; } = new();

        public void FailCommit() => failed.SetResult();

        public void Dispose() => listener.Stop();

        private async Task AcceptAsync()
        {
            try
            {
                while (true)
                {
                    _ = ServeAsync(await listener.AcceptTcpClientAsync());
                }
            }
            catch (Exception ex) when (ex is SocketException or ObjectDisposedException)
            {
                // The test has ended.
            }
        }

        private async Task ServeAsync(TcpClient client)
        {
            using var owned = client;
            using var stream = new BufferedStream(client.GetStream(), 64 * 1024);
            var request = await ReadLineAsync(stream);
            var length = 0;
            for (var line = await ReadLineAsync(stream); line.Length > 0; line = await ReadLineAsync(stream))
            {
                if (line.StartsWith("content-length:", StringComparison.OrdinalIgnoreCase))
                {
                    length = int.Parse(line.Split(':')[1]);
                }
            }

            await stream.ReadExactlyAsync(new byte[length]);
            Requests.Enqueue(request.Split(' ')[0]);

            var status = 200;
            if (request.Contains("uploadId=id") && request.StartsWith("POST"))
            {
                committing.SetResult();
                await failed.Task;
                status = 500;
            }

            const string body = "<InitiateMultipartUploadResult><UploadId>id</UploadId></InitiateMultipartUploadResult>";
            await stream.WriteAsync(Encoding.ASCII.GetBytes(
                $"HTTP/1.1 {status} Status\r\nConnection: close\r\nETag: \"etag\"\r\nContent-Length: {body.Length}\r\n\r\n{body}"));
        }

        private static async Task<string> ReadLineAsync(Stream stream)
        {
            var line = new StringBuilder();
            var one = new byte[1];
            while (await stream.ReadAsync(one) > 0 && one[0] != '\n')
            {
                line.Append((char)one[0]);
            }

            return line.ToString().TrimEnd('\r');
        }
    }

    /// <summary>
    /// A file system operator with one committed file. It stages writes in a
    /// separate directory, so that tests can see unfinished ones.
    /// </summary>
    private sealed class StagedFiles : IDisposable
    {
        public const string Path = "target.txt";

        public static readonly byte[] Contents = "previous contents"u8.ToArray();

        private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("opendal-staged-");
        private readonly DirectoryInfo staging;

        public StagedFiles(bool staged = true)
        {
            staging = root.CreateSubdirectory("staging");
            var options = new Dictionary<string, string> { ["root"] = root.CreateSubdirectory("storage").FullName };
            if (staged)
            {
                options["atomic_write_dir"] = staging.FullName;
            }

            Op = new Operator("fs", options);
            Op.Write(Path, Contents);
        }

        public Operator Op { get; }

        public IEnumerable<FileInfo> Staged => staging.EnumerateFiles();

        public void AssertUnchanged()
        {
            Assert.Empty(Staged);
            Assert.Equal(Contents, Op.Read(Path));
        }

        public void Dispose()
        {
            Op.Dispose();
            root.Delete(recursive: true);
        }
    }
}
