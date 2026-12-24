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

namespace OpenDAL.Tests;

/// <summary>
/// A minimal HTTP server, for tests that control when and how a service answers.
/// </summary>
internal sealed class LoopbackServer : IDisposable
{
    private readonly TcpListener listener = new(IPAddress.Loopback, 0);
    private readonly Func<Request, Task<Response>> handler;

    public LoopbackServer(Func<Request, Task<Response>> handler)
    {
        this.handler = handler;
        listener.Start();
        _ = AcceptAsync();
    }

    public string Endpoint => $"http://127.0.0.1:{((IPEndPoint)listener.LocalEndpoint).Port}";

    /// <summary>
    /// Gets the requests in the order in which the server answered them.
    /// </summary>
    public ConcurrentQueue<Request> Answered { get; } = new();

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
            // The test stopped the server.
        }
    }

    private async Task ServeAsync(TcpClient client)
    {
        using (client)
        {
            try
            {
                var stream = client.GetStream();
                var request = await ReadRequestAsync(stream);
                var response = await handler(request);
                Answered.Enqueue(request);

                var head = new StringBuilder($"HTTP/1.1 {response.Status} Status\r\nConnection: close\r\n");
                head.Append($"Content-Length: {response.Body.Length}\r\n");
                foreach (var (name, value) in response.Headers)
                {
                    head.Append($"{name}: {value}\r\n");
                }

                await stream.WriteAsync(Encoding.ASCII.GetBytes(head.Append("\r\n").ToString()));
                await stream.WriteAsync(response.Body);
            }
            catch (IOException)
            {
                // The client went away.
            }
        }
    }

    private static async Task<Request> ReadRequestAsync(NetworkStream stream)
    {
        var reader = new BufferedStream(stream, 64 * 1024);
        var lines = new List<string>();
        for (var line = await ReadLineAsync(reader); line.Length > 0; line = await ReadLineAsync(reader))
        {
            lines.Add(line);
        }

        var headers = lines.Skip(1)
            .Select(line => line.Split(':', 2))
            .ToDictionary(pair => pair[0], pair => pair[1].Trim(), StringComparer.OrdinalIgnoreCase);
        var body = new byte[headers.TryGetValue("Content-Length", out var length) ? int.Parse(length) : 0];
        await reader.ReadExactlyAsync(body);

        var parts = lines[0].Split(' ');
        return new Request(parts[0], parts[1], headers);
    }

    private static async Task<string> ReadLineAsync(Stream reader)
    {
        var line = new StringBuilder();
        var one = new byte[1];
        while (await reader.ReadAsync(one) > 0 && one[0] != '\n')
        {
            line.Append((char)one[0]);
        }

        return line.ToString().TrimEnd('\r');
    }

    internal sealed record Request(string Method, string Target, IReadOnlyDictionary<string, string> Headers);

    internal sealed record Response(int Status, byte[] Body, params (string Name, string Value)[] Headers)
    {
        public Response(int status, string body = "", params (string Name, string Value)[] headers)
            : this(status, Encoding.ASCII.GetBytes(body), headers)
        {
        }
    }
}
