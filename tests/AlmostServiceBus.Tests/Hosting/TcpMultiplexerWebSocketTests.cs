using System.Net;
using System.Net.Sockets;
using System.Net.WebSockets;
using System.Text;
using AlmostServiceBus.Core.Hosting;

namespace AlmostServiceBus.Tests.Hosting;

/// <summary>
/// AMQP over WebSockets on the multiplexer's public port: the upgrade for
/// <c>/$servicebus/websocket/</c> is answered by the multiplexer, the payload goes to the AMQP
/// backend through the same header-gated proxy as plain AMQP, and every other HTTP request still
/// reaches the HTTP backend unchanged.
/// </summary>
public class TcpMultiplexerWebSocketTests : IAsyncDisposable
{
    private static readonly byte[] SaslHeader = [0x41, 0x4D, 0x51, 0x50, 0x03, 0x01, 0x00, 0x00];
    private static readonly byte[] AmqpHeader = [0x41, 0x4D, 0x51, 0x50, 0x00, 0x01, 0x00, 0x00];
    private static readonly byte[] Outcome = Encoding.ASCII.GetBytes("<sasl-outcome>");
    private static readonly byte[] Open = Encoding.ASCII.GetBytes("<open>");

    private static readonly TimeSpan Deadline = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan QuietWindow = TimeSpan.FromMilliseconds(400);

    private readonly CancellationTokenSource _cts = new();

    public async ValueTask DisposeAsync()
    {
        await _cts.CancelAsync();
        _cts.Dispose();
    }

    private static int GetFreePort()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    /// <summary>
    /// A backend that writes <paramref name="chunksToSend"/> on accept, records what it receives
    /// until EOF (or <paramref name="expectBytes"/>), then closes if <paramref name="closeAfterSend"/>.
    /// </summary>
    private Task<byte[]> StartBackend(int port, byte[][] chunksToSend, int expectBytes, bool closeAfterSend = false)
    {
        var received = new TaskCompletionSource<byte[]>(TaskCreationOptions.RunContinuationsAsynchronously);
        var ct = _cts.Token;
        _ = Task.Run(async () =>
        {
            var listener = new TcpListener(IPAddress.Loopback, port);
            listener.Start();
            try
            {
                using var client = await listener.AcceptTcpClientAsync(ct);
                client.NoDelay = true;
                var stream = client.GetStream();
                foreach (var chunk in chunksToSend)
                {
                    await stream.WriteAsync(chunk, ct);
                    await stream.FlushAsync(ct);
                }
                var buffer = new byte[4096];
                var total = new MemoryStream();
                while (total.Length < expectBytes)
                {
                    var n = await stream.ReadAsync(buffer, ct);
                    if (n == 0) break;
                    total.Write(buffer, 0, n);
                }
                // Closing only after reading what was expected avoids a RST (unread data), which
                // could discard bytes still buffered in the multiplexer.
                received.TrySetResult(total.ToArray());
                if (closeAfterSend)
                    return;
                await Task.Delay(Timeout.Infinite, ct);
            }
            catch (Exception ex)
            {
                received.TrySetException(ex);
            }
            finally
            {
                listener.Stop();
            }
        }, ct);
        return received.Task;
    }

    private async Task<int> StartMultiplexer(int amqpPort, int httpPort)
    {
        var publicPort = GetFreePort();
        _ = new TcpMultiplexer(publicPort, amqpPort, httpPort).StartAsync(_cts.Token);
        await Task.Delay(100);
        return publicPort;
    }

    private static async Task<ClientWebSocket> ConnectWebSocketAsync(int port, string path = "/$servicebus/websocket/")
    {
        var ws = new ClientWebSocket();
        ws.Options.AddSubProtocol("AMQPWSB10");
        using var cts = new CancellationTokenSource(Deadline);
        await ws.ConnectAsync(new Uri($"ws://127.0.0.1:{port}{path}"), cts.Token);
        return ws;
    }

    private static async Task<byte[]> ReceiveBytesAsync(WebSocket ws, int count)
    {
        var buffer = new byte[count];
        var read = 0;
        using var cts = new CancellationTokenSource(Deadline);
        while (read < count)
        {
            var r = await ws.ReceiveAsync(buffer.AsMemory(read), cts.Token);
            if (r.MessageType == WebSocketMessageType.Close) break;
            read += r.Count;
        }
        return buffer[..read];
    }

    [Fact]
    public async Task Upgrade_SelectsAmqpSubProtocol_AndCarriesAmqpBothWays()
    {
        var amqpPort = GetFreePort();
        var backendReceived = StartBackend(amqpPort, [[.. AmqpHeader, .. Open]], expectBytes: 8 + 5);
        var port = await StartMultiplexer(amqpPort, GetFreePort());

        using var ws = await ConnectWebSocketAsync(port);
        Assert.Equal("AMQPWSB10", ws.SubProtocol);

        // Frames may be split across WebSocket messages in any way; the backend sees one stream.
        await ws.SendAsync(AmqpHeader[..3], WebSocketMessageType.Binary, true, CancellationToken.None);
        await ws.SendAsync(AmqpHeader[3..], WebSocketMessageType.Binary, true, CancellationToken.None);
        await ws.SendAsync("hello"u8.ToArray(), WebSocketMessageType.Binary, true, CancellationToken.None);

        Assert.Equal((byte[])[.. AmqpHeader, .. Open], await ReceiveBytesAsync(ws, AmqpHeader.Length + Open.Length));
        Assert.Equal((byte[])[.. AmqpHeader, .. "hello"u8.ToArray()], await backendReceived.WaitAsync(Deadline));
    }

    [Fact]
    public async Task Upgrade_GatesServerAmqpHeaderOnClients_LikePlainAmqp()
    {
        var amqpPort = GetFreePort();
        _ = StartBackend(amqpPort, [[.. Outcome, .. AmqpHeader, .. Open]], expectBytes: 16);
        var port = await StartMultiplexer(amqpPort, GetFreePort());

        using var ws = await ConnectWebSocketAsync(port);
        await ws.SendAsync(SaslHeader, WebSocketMessageType.Binary, true, CancellationToken.None);
        Assert.Equal(Outcome, await ReceiveBytesAsync(ws, Outcome.Length));

        // Header + open are still withheld: a short receive must not complete. Use a second
        // receive that we then let finish once the client header is sent.
        var buffer = new byte[AmqpHeader.Length + Open.Length];
        var pending = ws.ReceiveAsync(buffer.AsMemory(), CancellationToken.None).AsTask();
        Assert.NotSame(pending, await Task.WhenAny(pending, Task.Delay(QuietWindow)));

        await ws.SendAsync(AmqpHeader, WebSocketMessageType.Binary, true, CancellationToken.None);
        var first = await pending.WaitAsync(Deadline);
        var rest = await ReceiveBytesAsync(ws, buffer.Length - first.Count);
        Assert.Equal((byte[])[.. AmqpHeader, .. Open], (byte[])[.. buffer[..first.Count], .. rest]);
    }

    [Fact]
    public async Task BackendClosing_SendsWebSocketClose()
    {
        var amqpPort = GetFreePort();
        _ = StartBackend(amqpPort, [[.. AmqpHeader, .. Open]], expectBytes: AmqpHeader.Length, closeAfterSend: true);
        var port = await StartMultiplexer(amqpPort, GetFreePort());

        using var ws = await ConnectWebSocketAsync(port);
        await ws.SendAsync(AmqpHeader, WebSocketMessageType.Binary, true, CancellationToken.None);
        Assert.Equal((byte[])[.. AmqpHeader, .. Open], await ReceiveBytesAsync(ws, AmqpHeader.Length + Open.Length));

        using var cts = new CancellationTokenSource(Deadline);
        var r = await ws.ReceiveAsync(new byte[16].AsMemory(), cts.Token);
        Assert.Equal(WebSocketMessageType.Close, r.MessageType);
        Assert.Equal(WebSocketCloseStatus.NormalClosure, ws.CloseStatus);
    }

    [Fact]
    public async Task ClientClosing_EndsTheBackendStream()
    {
        var amqpPort = GetFreePort();
        var backendReceived = StartBackend(amqpPort, [], expectBytes: int.MaxValue);
        var port = await StartMultiplexer(amqpPort, GetFreePort());

        using var ws = await ConnectWebSocketAsync(port);
        await ws.SendAsync(AmqpHeader, WebSocketMessageType.Binary, true, CancellationToken.None);
        await ws.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, null, CancellationToken.None);

        // The backend reads to EOF, so this completes only if the close reached it as end of stream.
        Assert.Equal(AmqpHeader, await backendReceived.WaitAsync(Deadline));
    }

    [Fact]
    public async Task UpgradePathWithoutUpgradeHeaders_Gets400()
    {
        var port = await StartMultiplexer(GetFreePort(), GetFreePort());

        using var http = new HttpClient();
        var response = await http.GetAsync($"http://127.0.0.1:{port}/$servicebus/websocket/");

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
    }

    [Theory]
    [InlineData("GET /$servicebus/queues HTTP/1.1")]
    [InlineData("PUT /$servicebus/websocket-not HTTP/1.1")]
    [InlineData("GET /api/namespaces HTTP/1.1")]
    public async Task OtherHttpRequests_ReachHttpBackendByteForByte(string requestLine)
    {
        var httpPort = GetFreePort();
        var request = Encoding.ASCII.GetBytes($"{requestLine}\r\nHost: localhost\r\nContent-Length: 0\r\n\r\n");
        var backendReceived = StartBackend(httpPort, [], expectBytes: request.Length);
        var port = await StartMultiplexer(GetFreePort(), httpPort);

        using var client = new TcpClient();
        await client.ConnectAsync(IPAddress.Loopback, port);
        client.NoDelay = true;
        var stream = client.GetStream();

        // Split inside the request line so the multiplexer has to wait for the rest of it.
        await stream.WriteAsync(request.AsMemory(0, 6));
        await stream.FlushAsync();
        await Task.Delay(100);
        await stream.WriteAsync(request.AsMemory(6));

        Assert.Equal(request, await backendReceived.WaitAsync(Deadline));
    }
}
