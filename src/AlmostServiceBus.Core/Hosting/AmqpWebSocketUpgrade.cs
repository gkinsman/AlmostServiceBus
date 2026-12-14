using System.Net.WebSockets;
using System.Security.Cryptography;
using System.Text;

namespace AlmostServiceBus.Core.Hosting;

/// <summary>
/// Server side of AMQP over WebSockets (<c>ServiceBusTransportType.AmqpWebSockets</c>), as seen by
/// <see cref="TcpMultiplexer"/> on its HTTP branch.
/// </summary>
/// <remarks>
/// With <c>UseDevelopmentEmulator=true</c> the Azure SDKs dial
/// <c>ws://{endpoint host}:{endpoint port}/$servicebus/websocket/</c> with the <c>AMQPWSB10</c>
/// sub-protocol, so the upgrade arrives on the same public port as plain AMQP and the management
/// API. The multiplexer recognises it from the request line, completes the RFC 6455 handshake
/// itself and then treats the WebSocket payload exactly like a plain AMQP byte stream — including
/// the AMQP header gating in <see cref="TcpMultiplexer"/> — so no second listener is needed.
/// </remarks>
internal static class AmqpWebSocketUpgrade
{
    /// <summary>The path every Service Bus SDK uses for AMQP over WebSockets.</summary>
    public const string Path = "/$servicebus/websocket";

    /// <summary>The AMQP WebSocket binding's sub-protocol name.</summary>
    public const string SubProtocol = "AMQPWSB10";

    private const string WebSocketGuid = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

    /// <summary>The request line is never longer than this in practice; past it, it is not ours.</summary>
    public const int MaxRequestLineBytes = 8 * 1024;

    /// <summary>Upper bound on the whole upgrade request head.</summary>
    private const int MaxHeadBytes = 64 * 1024;

    private static readonly byte[] LineEnd = "\r\n"u8.ToArray();
    private static readonly byte[] HeadEnd = "\r\n\r\n"u8.ToArray();

    /// <summary>
    /// Reads from <paramref name="stream"/> into <paramref name="buffered"/> until it holds a full
    /// request line (or EOF, or <see cref="MaxRequestLineBytes"/>), and says whether that line is
    /// a GET for the AMQP WebSocket path. Everything read stays in <paramref name="buffered"/> so a
    /// plain HTTP request can be forwarded unchanged.
    /// </summary>
    public static async Task<bool> IsUpgradeRequestLineAsync(Stream stream, List<byte> buffered, CancellationToken ct)
    {
        if (!await ReadUntilAsync(stream, buffered, LineEnd, MaxRequestLineBytes, ct))
            return false;

        var lineLength = IndexOf(buffered, LineEnd);
        var line = Encoding.ASCII.GetString(buffered.GetRange(0, lineLength).ToArray());
        var parts = line.Split(' ');
        if (parts.Length != 3 || parts[0] != "GET")
            return false;

        var target = parts[1];
        var query = target.IndexOf('?');
        if (query >= 0)
            target = target[..query];
        target = target.Replace("%24", "$", StringComparison.OrdinalIgnoreCase).TrimEnd('/');
        return string.Equals(target, Path, StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>
    /// Completes the handshake for an upgrade request whose request line is already in
    /// <paramref name="buffered"/>. Returns a byte stream over the accepted WebSocket, or
    /// <c>null</c> after answering <c>400</c> when the request is not a valid upgrade.
    /// </summary>
    public static async Task<WebSocketByteStream?> AcceptAsync(Stream stream, List<byte> buffered, CancellationToken ct)
    {
        if (!await ReadUntilAsync(stream, buffered, HeadEnd, MaxHeadBytes, ct))
        {
            await RejectAsync(stream, "incomplete WebSocket upgrade request", ct);
            return null;
        }

        var headLength = IndexOf(buffered, HeadEnd) + HeadEnd.Length;
        var head = Encoding.ASCII.GetString(buffered.GetRange(0, headLength).ToArray());
        var headers = ParseHeaders(head);

        if (!HeaderHasToken(headers, "Upgrade", "websocket")
            || !HeaderHasToken(headers, "Connection", "upgrade")
            || !headers.TryGetValue("Sec-WebSocket-Key", out var key) || string.IsNullOrWhiteSpace(key)
            || !headers.TryGetValue("Sec-WebSocket-Version", out var version) || version.Trim() != "13")
        {
            await RejectAsync(stream, "not a WebSocket version 13 upgrade request", ct);
            return null;
        }

        // Echo AMQPWSB10 when offered (all Service Bus SDKs offer it, and they refuse a handshake
        // that does not select it). Never select a protocol the client did not offer.
        string? subProtocol = null;
        if (headers.TryGetValue("Sec-WebSocket-Protocol", out var offered)
            && offered.Split(',').Any(p => string.Equals(p.Trim(), SubProtocol, StringComparison.OrdinalIgnoreCase)))
        {
            subProtocol = SubProtocol;
        }

        var accept = Convert.ToBase64String(SHA1.HashData(Encoding.ASCII.GetBytes(key.Trim() + WebSocketGuid)));
        var response = new StringBuilder()
            .Append("HTTP/1.1 101 Switching Protocols\r\n")
            .Append("Upgrade: websocket\r\n")
            .Append("Connection: Upgrade\r\n")
            .Append("Sec-WebSocket-Accept: ").Append(accept).Append("\r\n");
        if (subProtocol is not null)
            response.Append("Sec-WebSocket-Protocol: ").Append(subProtocol).Append("\r\n");
        response.Append("\r\n");

        await stream.WriteAsync(Encoding.ASCII.GetBytes(response.ToString()), ct);
        await stream.FlushAsync(ct);

        // A client may legitimately pipeline its first frames behind the request head.
        var early = buffered.GetRange(headLength, buffered.Count - headLength).ToArray();
        Stream transport = early.Length == 0 ? stream : new PrefixedStream(early, stream);

        var webSocket = WebSocket.CreateFromStream(transport, new WebSocketCreationOptions
        {
            IsServer = true,
            SubProtocol = subProtocol,
            // AMQP has its own idle-timeout heartbeats; the managed WebSocket still answers pings.
            KeepAliveInterval = TimeSpan.Zero,
        });
        return new WebSocketByteStream(webSocket);
    }

    private static async Task RejectAsync(Stream stream, string reason, CancellationToken ct)
    {
        var body = Encoding.ASCII.GetBytes(reason);
        var response = Encoding.ASCII.GetBytes(
            $"HTTP/1.1 400 Bad Request\r\nContent-Type: text/plain\r\nContent-Length: {body.Length}\r\nConnection: close\r\n\r\n");
        await stream.WriteAsync(response, ct);
        await stream.WriteAsync(body, ct);
        await stream.FlushAsync(ct);
    }

    private static Dictionary<string, string> ParseHeaders(string head)
    {
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var line in head.Split("\r\n").Skip(1))
        {
            var colon = line.IndexOf(':');
            if (colon <= 0)
                continue;
            var name = line[..colon].Trim();
            var value = line[(colon + 1)..].Trim();
            headers[name] = headers.TryGetValue(name, out var existing) ? $"{existing}, {value}" : value;
        }
        return headers;
    }

    private static bool HeaderHasToken(Dictionary<string, string> headers, string name, string token) =>
        headers.TryGetValue(name, out var value)
        && value.Split(',').Any(t => string.Equals(t.Trim(), token, StringComparison.OrdinalIgnoreCase));

    /// <summary>Reads until <paramref name="buffered"/> contains <paramref name="terminator"/>; false on EOF or overflow.</summary>
    private static async Task<bool> ReadUntilAsync(Stream stream, List<byte> buffered, byte[] terminator, int max, CancellationToken ct)
    {
        var chunk = new byte[4096];
        while (IndexOf(buffered, terminator) < 0)
        {
            if (buffered.Count >= max)
                return false;
            var n = await stream.ReadAsync(chunk, ct);
            if (n == 0)
                return false;
            buffered.AddRange(chunk.AsSpan(0, n));
        }
        return true;
    }

    private static int IndexOf(List<byte> haystack, byte[] needle)
    {
        for (var i = 0; i + needle.Length <= haystack.Count; i++)
        {
            var match = true;
            for (var j = 0; j < needle.Length; j++)
            {
                if (haystack[i + j] != needle[j]) { match = false; break; }
            }
            if (match)
                return i;
        }
        return -1;
    }

    /// <summary>Serves bytes that were read ahead of the WebSocket handshake before the rest of the stream.</summary>
    private sealed class PrefixedStream(byte[] prefix, Stream inner) : Stream
    {
        private int _offset;

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken ct = default)
        {
            if (_offset < prefix.Length)
            {
                var n = Math.Min(buffer.Length, prefix.Length - _offset);
                prefix.AsMemory(_offset, n).CopyTo(buffer);
                _offset += n;
                return n;
            }
            return await inner.ReadAsync(buffer, ct);
        }

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken ct) =>
            ReadAsync(buffer.AsMemory(offset, count), ct).AsTask();

        public override int Read(byte[] buffer, int offset, int count) =>
            ReadAsync(buffer, offset, count, CancellationToken.None).GetAwaiter().GetResult();

        public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken ct = default) => inner.WriteAsync(buffer, ct);
        public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken ct) => inner.WriteAsync(buffer, offset, count, ct);
        public override void Write(byte[] buffer, int offset, int count) => inner.Write(buffer, offset, count);
        public override Task FlushAsync(CancellationToken ct) => inner.FlushAsync(ct);
        public override void Flush() => inner.Flush();

        public override bool CanRead => true;
        public override bool CanWrite => true;
        public override bool CanSeek => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
    }
}

/// <summary>
/// Presents a server-side WebSocket as a plain byte stream: reads concatenate the payload of the
/// client's binary messages (AMQP frames may span or share messages), each write is sent as one
/// binary message, and a received close frame reads as end of stream.
/// </summary>
internal sealed class WebSocketByteStream(WebSocket webSocket) : Stream
{
    public WebSocket WebSocket => webSocket;

    public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken ct = default)
    {
        if (buffer.Length == 0)
            return 0;

        while (true)
        {
            if (webSocket.State is not (WebSocketState.Open or WebSocketState.CloseSent))
                return 0;

            var result = await webSocket.ReceiveAsync(buffer, ct);
            if (result.MessageType == WebSocketMessageType.Close)
                return 0;
            if (result.Count > 0)
                return result.Count;
            // An empty data frame is not end of stream; keep reading.
        }
    }

    public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken ct = default) =>
        buffer.IsEmpty
            ? ValueTask.CompletedTask
            : webSocket.SendAsync(buffer, WebSocketMessageType.Binary, endOfMessage: true, ct);

    /// <summary>
    /// Sends our close frame (the server has nothing more to say). Completes the closing handshake
    /// when the client closed first; otherwise the client's reply ends its own read loop.
    /// </summary>
    public async Task CloseOutputAsync()
    {
        if (webSocket.State is not (WebSocketState.Open or WebSocketState.CloseReceived))
            return;
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(2));
        try { await webSocket.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, null, timeout.Token); }
        catch { }
    }

    public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken ct) =>
        ReadAsync(buffer.AsMemory(offset, count), ct).AsTask();

    public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken ct) =>
        WriteAsync(buffer.AsMemory(offset, count), ct).AsTask();

    public override int Read(byte[] buffer, int offset, int count) =>
        ReadAsync(buffer, offset, count, CancellationToken.None).GetAwaiter().GetResult();

    public override void Write(byte[] buffer, int offset, int count) =>
        WriteAsync(buffer, offset, count, CancellationToken.None).GetAwaiter().GetResult();

    public override Task FlushAsync(CancellationToken ct) => Task.CompletedTask;
    public override void Flush() { }

    protected override void Dispose(bool disposing)
    {
        if (disposing)
            webSocket.Dispose();
        base.Dispose(disposing);
    }

    public override bool CanRead => true;
    public override bool CanWrite => true;
    public override bool CanSeek => false;
    public override long Length => throw new NotSupportedException();
    public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
    public override void SetLength(long value) => throw new NotSupportedException();
}
