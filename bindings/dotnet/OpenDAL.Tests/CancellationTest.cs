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

using System.Net;
using System.Net.Sockets;
using OpenDAL.Layer;

namespace OpenDAL.Tests;

public sealed class CancellationTest
{
    private const int TestTimeout = 60_000;

    private static readonly Dictionary<string, Func<Operator, CancellationToken, Task>> Operations = new()
    {
        ["read"] = (op, token) => op.ReadAsync("path", cancellationToken: token),
        ["write"] = (op, token) => op.WriteAsync("path", new byte[1], cancellationToken: token),
        ["stat"] = (op, token) => op.StatAsync("path", cancellationToken: token),
        ["exists"] = (op, token) => op.ExistsAsync("path", token),
        ["delete"] = (op, token) => op.DeleteAsync("path", cancellationToken: token),
        ["delete many"] = (op, token) => op.DeleteManyAsync(["path", "other"], token),
        ["copy"] = (op, token) => op.CopyAsync("path", "other", cancellationToken: token),
        ["create directory"] = (op, token) => op.CreateDirAsync("path/", token),
        ["check"] = (op, token) => op.CheckAsync(token),
        ["list"] = (op, token) => op.ListAsync("path/", cancellationToken: token),
        ["enumerate"] = async (op, token) =>
        {
            await foreach (var _ in op.EnumerateEntriesAsync("path/", cancellationToken: token))
            {
            }
        },
        ["read stream"] = async (op, token) =>
        {
            using var input = op.OpenReadStream("path");
            await input.ReadExactlyAsync(new byte[1], token);
        },
        ["write stream"] = async (op, token) =>
        {
            await using var output = op.OpenWriteStream("path");
            await output.WriteAsync(new byte[1], token);
            await output.CompleteAsync(token);
        },
    };

    private static CancellationToken CT => TestContext.Current.CancellationToken;

    public static TheoryData<string> OperationNames => new(Operations.Keys);

    [Theory(Timeout = TestTimeout)]
    [MemberData(nameof(OperationNames))]
    public async Task Cancel_StopsThePendingRequest(string operation)
    {
        // The server accepts connections, but never answers.
        using var server = new TcpListener(IPAddress.Loopback, 0);
        server.Start();
        using var op = new Operator("s3", new Dictionary<string, string>
        {
            ["bucket"] = "bucket",
            ["endpoint"] = $"http://127.0.0.1:{((IPEndPoint)server.LocalEndpoint).Port}",
            ["region"] = "us-east-1",
            ["access_key_id"] = "id",
            ["secret_access_key"] = "secret",
            ["disable_config_load"] = "true",
        });
        using var cts = new CancellationTokenSource();

        var pending = Operations[operation](op, cts.Token);
        using var client = await server.AcceptTcpClientAsync(CT);
        var connection = client.GetStream();
        Assert.NotEqual(0, await connection.ReadAsync(new byte[64 * 1024], CT));
        await cts.CancelAsync();

        var error = await Assert.ThrowsAnyAsync<OperationCanceledException>(() => pending);
        Assert.Equal(cts.Token, error.CancellationToken);

        // The connection stays open for as long as the operation still runs.
        try
        {
            await connection.CopyToAsync(Stream.Null, CT);
        }
        catch (IOException)
        {
            // Some platforms reset the connection instead of closing it.
        }
    }

    [Fact(Timeout = TestTimeout)]
    public async Task Cancel_RacingWithCompletion_EndsOnlyItsOwnOperation()
    {
        using var op = new Operator("memory");
        await op.WriteAsync("path", [1, 2, 3], cancellationToken: CT);

        await Parallel.ForAsync(0, 5000, CT, async (i, _) =>
        {
            using var cts = new CancellationTokenSource();
            var canceled = op.ReadAsync("path", cancellationToken: cts.Token);
            var other = op.ReadAsync("path", cancellationToken: CT);
            Thread.SpinWait(i % 500);
            cts.Cancel();

            try
            {
                Assert.Equal([1, 2, 3], await canceled);
            }
            catch (OperationCanceledException)
            {
            }

            Assert.Equal([1, 2, 3], await other);
        });
    }

    [Fact(Timeout = TestTimeout)]
    public async Task CanceledStreamRead_NextReadContinuesAtTheSamePosition()
    {
        using var op = new Operator("memory");
        op.Write("source", "abcdefgh"u8.ToArray());

        // The second chunk exceeds the burst and stays pending for a second.
        using var throttled = op.WithLayer(new ThrottleLayer(bandwidth: 4, burst: 4));
        using var input = throttled.OpenReadStream("source", new() { Length = 8, Chunk = 4 });
        var buffer = new byte[8];
        Assert.Equal(4, await input.ReadAsync(buffer, CT));

        using var cts = new CancellationTokenSource();
        var pending = input.ReadAsync(buffer.AsMemory(4), cts.Token).AsTask();
        await cts.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => pending);

        await input.ReadExactlyAsync(buffer.AsMemory(4), CT);
        Assert.Equal("abcdefgh"u8.ToArray(), buffer);
        Assert.Equal(0, await input.ReadAsync(buffer, CT));
    }
}
