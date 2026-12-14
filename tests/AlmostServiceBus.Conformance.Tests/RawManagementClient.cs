using System.Globalization;
using System.Net;
using System.Security.Cryptography;
using System.Text;
using Amqp;
using Amqp.Framing;
using Amqp.Sasl;
using Amqp.Types;

namespace AlmostServiceBus.Conformance.Tests;

/// <summary>
/// A bare AMQP client for an entity's <c>$management</c> node, for the requests the .NET SDK can't
/// make: it only settles through <c>$management</c> for deferred messages, while the JS and Java
/// SDKs settle any message there once its receive link has gone. Authenticates with a CBS
/// put-token, which both Azure and the emulator accept, so the same code runs against either.
/// </summary>
internal sealed class RawManagementClient : IAsyncDisposable
{
    private readonly Connection _connection;
    private readonly Session _session;
    private readonly SenderLink _sender;
    private readonly ReceiverLink _receiver;
    private readonly string _replyTo;

    private RawManagementClient(Connection connection, Session session, SenderLink sender, ReceiverLink receiver, string replyTo)
    {
        _connection = connection;
        _session = session;
        _sender = sender;
        _receiver = receiver;
        _replyTo = replyTo;
    }

    /// <summary>A management reply: the status code and, for a failure, the error condition.</summary>
    public sealed record Reply(int StatusCode, string? ErrorCondition, string? Description);

    public static async Task<RawManagementClient> ConnectAsync(string connectionString, string entityPath)
    {
        var parts = connectionString.Split(';', StringSplitOptions.RemoveEmptyEntries)
            .Select(p => p.Split('=', 2))
            .ToDictionary(p => p[0].Trim(), p => p.Length > 1 ? p[1].Trim() : "", StringComparer.OrdinalIgnoreCase);
        var endpoint = new Uri(parts["Endpoint"]);
        var keyName = parts["SharedAccessKeyName"];
        var key = parts["SharedAccessKey"];
        var emulator = parts.TryGetValue("UseDevelopmentEmulator", out var dev)
            && string.Equals(dev, "true", StringComparison.OrdinalIgnoreCase);

        var address = emulator
            ? new Address($"amqp://{endpoint.Host}:{(endpoint.IsDefaultPort ? 5672 : endpoint.Port)}")
            : new Address($"amqps://{endpoint.Host}:5671");
        var factory = new ConnectionFactory();
        factory.SASL.Profile = SaslProfile.Anonymous;
        var connection = await factory.CreateAsync(address);
        var session = new Session(connection);

        var audience = $"sb://{endpoint.Host}/{entityPath}";
        await PutTokenAsync(session, audience, CreateSasToken(audience, keyName, key));

        var managementAddress = $"{entityPath}/$management";
        var replyTo = $"reply-{Guid.NewGuid():N}";
        var sender = new SenderLink(session, $"mgmt-sender-{Guid.NewGuid():N}",
            new Target { Address = managementAddress }, null);
        var receiver = new ReceiverLink(session, $"mgmt-receiver-{Guid.NewGuid():N}",
            new Attach { Source = new Source { Address = managementAddress }, Target = new Target { Address = replyTo } }, null);
        receiver.SetCredit(10);

        return new RawManagementClient(connection, session, sender, receiver, replyTo);
    }

    /// <summary>
    /// Sends <c>com.microsoft:update-disposition</c> for one lock token. <paramref name="status"/>
    /// is the service's wire value: completed, abandoned, suspended (dead-letter) or defered.
    /// </summary>
    public Task<Reply> UpdateDispositionAsync(string lockToken, string status)
    {
        var body = new Map
        {
            ["lock-tokens"] = new[] { Guid.Parse(lockToken) },
            ["disposition-status"] = status,
        };
        if (status == "suspended")
        {
            body["deadletter-reason"] = "lock-deadline-test";
            body["deadletter-description"] = "dead-lettered by the lock-deadline conformance test";
        }
        return RequestAsync("com.microsoft:update-disposition", body);
    }

    private async Task<Reply> RequestAsync(string operation, Map body)
    {
        var request = new Message(body)
        {
            Properties = new Properties { MessageId = Guid.NewGuid().ToString(), ReplyTo = _replyTo },
            ApplicationProperties = new ApplicationProperties
            {
                ["operation"] = operation,
                ["com.microsoft:server-timeout"] = 30_000u,
            },
        };
        await _sender.SendAsync(request);
        var response = await _receiver.ReceiveAsync(TimeSpan.FromSeconds(30))
            ?? throw new TimeoutException($"No reply to {operation} within 30s.");
        _receiver.Accept(response);
        return ToReply(response);
    }

    private static Reply ToReply(Message response)
    {
        var props = response.ApplicationProperties;
        // $management replies use statusCode; $cbs uses status-code.
        var status = Convert.ToInt32(props["statusCode"] ?? props["status-code"], CultureInfo.InvariantCulture);
        return new Reply(status, props["errorCondition"]?.ToString(),
            (props["statusDescription"] ?? props["status-description"])?.ToString());
    }

    private static async Task PutTokenAsync(Session session, string audience, string token)
    {
        var replyTo = $"cbs-reply-{Guid.NewGuid():N}";
        var sender = new SenderLink(session, $"cbs-sender-{Guid.NewGuid():N}", new Target { Address = "$cbs" }, null);
        var receiver = new ReceiverLink(session, $"cbs-receiver-{Guid.NewGuid():N}",
            new Attach { Source = new Source { Address = "$cbs" }, Target = new Target { Address = replyTo } }, null);
        receiver.SetCredit(1);
        try
        {
            await sender.SendAsync(new Message(token)
            {
                Properties = new Properties { MessageId = Guid.NewGuid().ToString(), ReplyTo = replyTo },
                ApplicationProperties = new ApplicationProperties
                {
                    ["operation"] = "put-token",
                    ["type"] = "servicebus.windows.net:sastoken",
                    ["name"] = audience,
                },
            });
            var response = await receiver.ReceiveAsync(TimeSpan.FromSeconds(30))
                ?? throw new TimeoutException("No reply to the CBS put-token within 30s.");
            receiver.Accept(response);
            var reply = ToReply(response);
            if (reply.StatusCode is not (200 or 202))
                throw new InvalidOperationException($"CBS put-token refused: {reply.StatusCode} {reply.Description}");
        }
        finally
        {
            await sender.CloseAsync();
            await receiver.CloseAsync();
        }
    }

    private static string CreateSasToken(string audience, string keyName, string key)
    {
        var expiry = DateTimeOffset.UtcNow.AddHours(1).ToUnixTimeSeconds().ToString(CultureInfo.InvariantCulture);
        var encodedAudience = WebUtility.UrlEncode(audience);
        using var hmac = new HMACSHA256(Encoding.UTF8.GetBytes(key));
        var signature = Convert.ToBase64String(hmac.ComputeHash(Encoding.UTF8.GetBytes(encodedAudience + "\n" + expiry)));
        return $"SharedAccessSignature sr={encodedAudience}&sig={WebUtility.UrlEncode(signature)}&se={expiry}&skn={WebUtility.UrlEncode(keyName)}";
    }

    public async ValueTask DisposeAsync()
    {
        try
        {
            await _sender.CloseAsync();
            await _receiver.CloseAsync();
            await _session.CloseAsync();
        }
        finally
        {
            await _connection.CloseAsync();
        }
    }
}
