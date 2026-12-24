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

namespace OpenDAL;

using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

internal static class AsyncStateRegistry
{
    // Native code finds the operation to cancel by this id. Another copy of this
    // assembly can share the native library, so do not start at the same value.
    private static long nextAsyncStateId = Random.Shared.NextInt64();
    private static readonly ConcurrentDictionary<long, object> AsyncStates = new();

    public static long Register<T>(out AsyncState<T> state)
    {
        state = new AsyncState<T>();

        while (true)
        {
            var id = Interlocked.Increment(ref nextAsyncStateId);
            if (id == 0)
            {
                continue;
            }

            if (AsyncStates.TryAdd(id, state))
            {
                state.Context = id;
                return id;
            }
        }
    }

    public static void Unregister(long context)
    {
        AsyncStates.TryRemove(context, out _);
    }

    public static bool TryTake<TState>(long context, [NotNullWhen(true)] out TState? state) where TState : class
    {
        state = null;
        if (!AsyncStates.TryRemove(context, out var value))
        {
            return false;
        }

        state = value as TState;
        return state is not null;
    }

    /// <summary>
    /// Requests that a native operation stops. Its state stays registered until a
    /// native callback reports that the operation finished or stopped.
    /// </summary>
    public static unsafe void Cancel(long context)
    {
        NativeMethods.operation_cancel(context, &OnOperationCanceled);
    }

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static void OnOperationCanceled(long context)
    {
        if (TryTake<IAsyncState>(context, out var state))
        {
            state.SetCanceled();
        }
    }
}

internal interface IAsyncState
{
    void SetCanceled();
}

internal sealed class AsyncState<T> : IAsyncState
{
    private readonly object cancellationSync = new();
    private CancellationToken cancellationToken;
    private CancellationTokenRegistration cancellationRegistration;
    private bool cancellationDisposed;

    internal long Context { get; set; }

    public TaskCompletionSource<T> Completion { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public void BindCancellation(CancellationToken cancellationToken)
    {
        if (!cancellationToken.CanBeCanceled || Volatile.Read(ref cancellationDisposed))
        {
            return;
        }

        this.cancellationToken = cancellationToken;
        var registration = cancellationToken.Register(
            static value => AsyncStateRegistry.Cancel(((AsyncState<T>)value!).Context),
            this);

        var disposeNow = false;
        lock (cancellationSync)
        {
            if (cancellationDisposed)
            {
                disposeNow = true;
            }
            else
            {
                cancellationRegistration = registration;
            }
        }

        if (disposeNow)
        {
            registration.Dispose();
        }
    }

    public void DisposeCancellation()
    {
        CancellationTokenRegistration registration;
        lock (cancellationSync)
        {
            if (cancellationDisposed)
            {
                return;
            }

            cancellationDisposed = true;
            registration = cancellationRegistration;
            cancellationRegistration = default;
        }

        registration.Dispose();
    }

    public void SetCanceled()
    {
        DisposeCancellation();
        Completion.TrySetCanceled(cancellationToken);
    }
}