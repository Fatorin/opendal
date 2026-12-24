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
using OpenDAL.Options;

namespace OpenDAL.Tests;

/// <summary>
/// Covers Rust panics at the native boundary. The operator under test panics on
/// paths containing <c>panic</c> and in <c>Check</c>, and forwards other paths
/// to the memory service.
/// </summary>
/// <remarks>
/// Build the native library with <c>--features test-native-panics</c> to run
/// these tests.
/// </remarks>
public sealed class NativePanicTest
{
    private const string LayerExport = "operator_layer_test_panic";

    private static CancellationToken CT => TestContext.Current.CancellationToken;

    [DllImport("opendal_dotnet", EntryPoint = LayerExport, CallingConvention = CallingConvention.Cdecl)]
    private static extern OpenDALOperatorResult ApplyPanicLayer(Operator op);

    // Each entry reaches a different native export. The key is the operation
    // name in the panic message, plus a suffix where exports share one.
    private static readonly Dictionary<string, Action<Operator>> SyncOperations = new()
    {
        ["stat"] = op => op.Stat("panic"),
        ["stat (exists)"] = op => op.Exists("panic"),
        ["list (check)"] = op => op.Check(),
        ["list"] = op => op.List("panic/"),
        ["list (enumerate)"] = op => op.EnumerateEntries("panic/").Count(),
        ["read"] = op => op.Read("panic"),
        ["read (stream)"] = op =>
        {
            using var stream = op.OpenReadStream("panic");
            stream.ReadByte();
        },
        ["write"] = op => op.Write("panic", [1]),
        ["write (native buffer)"] = op =>
        {
            using var buffer = op.AllocateWriteBuffer();
            buffer.GetSpan()[0] = 1;
            buffer.Advance(1);
            op.Write("panic", buffer);
        },
        ["write (stream)"] = op =>
        {
            using var stream = op.OpenWriteStream("panic");
            stream.WriteByte(1);
            stream.Flush();
        },
        ["write (stream dispose)"] = op =>
        {
            using var stream = op.OpenWriteStream("panic");
            stream.WriteByte(1);
        },
        ["close (stream)"] = op =>
        {
            using var stream = op.OpenWriteStream("panic");
            stream.Complete();
        },
        ["abort (stream)"] = op =>
        {
            using var stream = op.OpenWriteStream("panic");
            stream.Abort();
        },
        ["delete"] = op => op.Delete("panic"),
        ["delete (many)"] = op => op.DeleteMany(["ok", "panic"]),
        ["create_dir"] = op => op.CreateDir("panic/"),
        ["copy"] = op => op.Copy("panic", "target"),
        ["rename"] = op => op.Rename("panic", "target"),
        ["restore"] = op => op.Restore("panic"),
        ["compose"] = op => op.Compose(["ok"], "panic"),
    };

    private static readonly Dictionary<string, Func<Operator, Task>> AsyncOperations = new()
    {
        ["stat"] = op => op.StatAsync("panic"),
        ["stat (exists)"] = op => op.ExistsAsync("panic"),
        ["list (check)"] = op => op.CheckAsync(),
        ["list"] = op => op.ListAsync("panic/"),
        ["list (enumerate)"] = async op =>
        {
            await foreach (var _ in op.EnumerateEntriesAsync("panic/"))
            {
            }
        },
        ["read"] = op => op.ReadAsync("panic"),
        ["read (stream)"] = async op =>
        {
            using var stream = op.OpenReadStream("panic");
            _ = await stream.ReadAsync(new byte[1]);
        },
        ["write"] = op => op.WriteAsync("panic", [1]),
        ["write (native buffer)"] = async op =>
        {
            using var buffer = op.AllocateWriteBuffer();
            buffer.GetSpan()[0] = 1;
            buffer.Advance(1);
            await op.WriteAsync("panic", buffer);
        },
        ["write (stream)"] = async op =>
        {
            using var stream = op.OpenWriteStream("panic");
            await stream.WriteAsync(new byte[1]);
            await stream.FlushAsync();
        },
        ["write (stream dispose)"] = async op =>
        {
            await using var stream = op.OpenWriteStream("panic");
            stream.WriteByte(1);
        },
        ["close (stream)"] = async op =>
        {
            using var stream = op.OpenWriteStream("panic");
            await stream.CompleteAsync();
        },
        ["abort (stream)"] = async op =>
        {
            using var stream = op.OpenWriteStream("panic");
            await stream.AbortAsync();
        },
        ["delete"] = op => op.DeleteAsync("panic"),
        ["delete (many)"] = op => op.DeleteManyAsync(["ok", "panic"]),
        ["create_dir"] = op => op.CreateDirAsync("panic/"),
        ["copy"] = op => op.CopyAsync("panic", "target"),
        ["rename"] = op => op.RenameAsync("panic", "target"),
        ["restore"] = op => op.RestoreAsync("panic"),
        ["compose"] = op => op.ComposeAsync(["ok"], "panic"),
        ["presign (read)"] = op => op.PresignReadAsync("panic", TimeSpan.FromMinutes(1)),
        ["presign (write)"] = op => op.PresignWriteAsync("panic", TimeSpan.FromMinutes(1)),
        ["presign (stat)"] = op => op.PresignStatAsync("panic", TimeSpan.FromMinutes(1)),
        ["presign (delete)"] = op => op.PresignDeleteAsync("panic", TimeSpan.FromMinutes(1)),
    };

    public static TheoryData<string> SyncOperationNames => [.. SyncOperations.Keys];

    public static TheoryData<string> AsyncOperationNames => [.. AsyncOperations.Keys];

    [Theory]
    [MemberData(nameof(SyncOperationNames))]
    public void SyncPanic_ThrowsAndOperatorStaysUsable(string operation)
    {
        using var op = CreatePanickingOperator();

        var error = Assert.Throws<OpenDALPanicException>(() => SyncOperations[operation](op));

        AssertPanic(error, operation);
        op.Write("ok", [1, 2, 3]);
        Assert.Equal([1, 2, 3], op.Read("ok"));
    }

    [Theory]
    [MemberData(nameof(AsyncOperationNames))]
    public async Task AsyncPanic_CompletesTaskAndOperatorStaysUsable(string operation)
    {
        using var op = CreatePanickingOperator();

        // Without containment the callback never runs, so bound the wait.
        var error = await Assert.ThrowsAsync<OpenDALPanicException>(
            () => AsyncOperations[operation](op).WaitAsync(TimeSpan.FromSeconds(30), CT));

        AssertPanic(error, operation);
        await op.WriteAsync("ok", [1, 2, 3], cancellationToken: CT);
        Assert.Equal([1, 2, 3], await op.ReadAsync("ok", cancellationToken: CT));
    }

    [Fact]
    public async Task PanickedWriteStream_CanAbortAndNeverCommits()
    {
        using var op = CreatePanickingOperator(out var inner);
        using var _ = inner;

        using (var stream = op.OpenWriteStream("panic-sync"))
        {
            stream.WriteByte(1);
            Assert.Throws<OpenDALPanicException>(stream.Flush);
            stream.Abort();
        }

        await using (var stream = op.OpenWriteStream("panic-async"))
        {
            await stream.WriteAsync(new byte[1], CT);
            await Assert.ThrowsAsync<OpenDALPanicException>(() => stream.FlushAsync(CT));
            await stream.AbortAsync();
        }

        using (var stream = op.OpenWriteStream("panic-dispose"))
        {
            stream.WriteByte(1);
            Assert.Throws<OpenDALPanicException>(stream.Flush);
        }

        Assert.False(inner.Exists("panic-sync"));
        Assert.False(inner.Exists("panic-async"));
        Assert.False(inner.Exists("panic-dispose"));
    }

    [Fact]
    public void PanickedReadStream_RejectsFurtherReads()
    {
        using var op = CreatePanickingOperator(out var inner);
        using var _ = inner;
        inner.Write("panic", [1, 2, 3]);
        using var stream = op.OpenReadStream("panic");

        AssertPanic(Assert.Throws<OpenDALPanicException>(() => stream.ReadByte()), "read");

        // A second read must not report the end of the stream or resume it.
        var error = Assert.Throws<OpenDALPanicException>(() => stream.ReadByte());
        Assert.Contains("unusable", error.Message);
    }

    [Fact]
    public async Task PanickedChunk_FailsTheWholeConcurrentRead()
    {
        using var op = CreatePanickingOperator(out var inner);
        using var _ = inner;
        inner.Write("panic", new byte[64]);

        // The core reads chunks on tasks of its own. Only one of them panics.
        var error = await Assert.ThrowsAsync<OpenDALPanicException>(
            () => op.ReadAsync("panic", new ReadOptions { Length = 64, Chunk = 8, Concurrent = 4 }, CT)
                .WaitAsync(TimeSpan.FromSeconds(30), CT));

        AssertPanic(error, "read");
    }

    [Fact]
    public async Task ConcurrentPanics_DoNotDisturbOtherOperations()
    {
        // One worker thread, so a panic that took it down would stall the rest.
        using var executor = new Executor(1);
        using var op = CreatePanickingOperator(out var inner, executor);
        using var _ = inner;
        await op.WriteAsync("ok", [1, 2, 3], cancellationToken: CT);

        var results = await Task.WhenAll(Enumerable.Range(0, 1000).Select(async i =>
        {
            if (i % 2 == 0)
            {
                return (await op.ReadAsync("ok", cancellationToken: CT)).Length == 3;
            }

            var error = await Assert.ThrowsAsync<OpenDALPanicException>(() => op.StatAsync("panic", cancellationToken: CT));
            return error.Code == ErrorCode.Unexpected;
        })).WaitAsync(TimeSpan.FromSeconds(60), CT);

        Assert.All(results, Assert.True);
    }

    private static void AssertPanic(OpenDALPanicException error, string operation)
    {
        Assert.Equal(ErrorCode.Unexpected, error.Code);
        Assert.Equal($"native code panicked: panic during {operation.Split(' ')[0]}", error.Message);
    }

    private static Operator CreatePanickingOperator()
    {
        using var op = CreatePanickingOperator(out var inner);
        inner.Dispose();
        return op.Duplicate();
    }

    private static Operator CreatePanickingOperator(out Operator inner, Executor? executor = null)
    {
        var library = NativeLibrary.Load("opendal_dotnet", typeof(Operator).Assembly, null);
        Assert.SkipUnless(
            NativeLibrary.TryGetExport(library, LayerExport, out _),
            "The native library was built without the test-native-panics feature.");

        inner = new Operator("memory", executor: executor);
        return inner.ApplyLayerResult(ApplyPanicLayer(inner));
    }
}
