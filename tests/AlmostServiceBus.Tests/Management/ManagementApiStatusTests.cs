using AlmostServiceBus.Core.Broker;
using AlmostServiceBus.Core.Management;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using System.Net;
using System.Text;

namespace AlmostServiceBus.Tests.Management;

/// <summary>The Atom XML <c>Status</c> element on queues, topics and subscriptions.</summary>
public class ManagementApiStatusTests : IAsyncLifetime
{
    private IHost _host = null!;
    private HttpClient _client = null!;
    private readonly NamespaceRegistry _registry = new();

    public async Task InitializeAsync()
    {
        _host = await new HostBuilder()
            .ConfigureWebHost(webBuilder =>
            {
                webBuilder.UseTestServer();
                webBuilder.ConfigureServices(services => services.AddRouting());
                webBuilder.Configure(app =>
                {
                    app.UseRouting();
                    app.UseEndpoints(endpoints => endpoints.MapServiceBusManagementApi(_registry));
                });
            })
            .StartAsync();
        _client = _host.GetTestClient();
    }

    public async Task DisposeAsync()
    {
        await _host.StopAsync();
        _host.Dispose();
    }

    private NamespaceContext Ns => _registry.GetOrCreate("default");

    private static StringContent Xml(string xml) => new(xml, Encoding.UTF8, "application/atom+xml");

    private Task<HttpResponseMessage> Put(string path, string xml, bool update = false)
    {
        var request = new HttpRequestMessage(HttpMethod.Put, path) { Content = Xml(xml) };
        if (update)
            request.Headers.TryAddWithoutValidation("If-Match", "*");
        return _client.SendAsync(request);
    }

    private static string QueueXml(EntityStatus status) =>
        AtomXmlWriter.WriteQueueEntry(new QueueEntity("q") { Status = status });

    private static string TopicXml(EntityStatus status) =>
        AtomXmlWriter.WriteTopicEntry(new TopicEntity("t") { Status = status });

    private static string SubscriptionXml(EntityStatus status) =>
        AtomXmlWriter.WriteSubscriptionEntry(new SubscriptionEntity("s", "t") { Status = status });

    [Fact]
    public async Task Queue_CreateAndUpdateWithStatus_AppliesAndReportsIt()
    {
        var created = await Put("/q", QueueXml(EntityStatus.SendDisabled));
        Assert.Equal(HttpStatusCode.Created, created.StatusCode);
        Assert.Contains("<Status>SendDisabled</Status>", await created.Content.ReadAsStringAsync());
        Assert.Equal(EntityStatus.SendDisabled, Ns.GetQueue("q")!.Status);

        var updated = await Put("/q", QueueXml(EntityStatus.ReceiveDisabled), update: true);

        Assert.Equal(HttpStatusCode.OK, updated.StatusCode);
        Assert.Equal(EntityStatus.ReceiveDisabled, Ns.GetQueue("q")!.Status);
        Assert.Contains("<Status>ReceiveDisabled</Status>", await (await _client.GetAsync("/q")).Content.ReadAsStringAsync());
    }

    [Fact]
    public async Task Queue_UpdateWithoutStatus_KeepsIt()
    {
        await Put("/q", QueueXml(EntityStatus.Disabled));
        var withoutStatus = QueueXml(EntityStatus.Active).Replace("<Status>Active</Status>", "");

        await Put("/q", withoutStatus, update: true);

        Assert.Equal(EntityStatus.Disabled, Ns.GetQueue("q")!.Status);
    }

    [Fact]
    public async Task Topic_StatusRoundTrips()
    {
        await Put("/t", TopicXml(EntityStatus.Disabled));

        Assert.Equal(EntityStatus.Disabled, Ns.GetTopic("t")!.Status);
        Assert.Contains("<Status>Disabled</Status>", await (await _client.GetAsync("/t")).Content.ReadAsStringAsync());
    }

    [Fact]
    public async Task Topic_ReceiveDisabled_IsRefusedWith400AndNotCreated()
    {
        var response = await Put("/t", TopicXml(EntityStatus.ReceiveDisabled));

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Contains("Entity 'Status' cannot be set to 'ReceiveDisabled' for 'default:Topic:t'.",
            WebUtility.HtmlDecode(await response.Content.ReadAsStringAsync()));
        Assert.Null(Ns.GetTopic("t"));
    }

    [Fact]
    public async Task Subscription_StatusRoundTrips_AndReportsDisabledWhileTheTopicIs()
    {
        await Put("/t", TopicXml(EntityStatus.Active));
        await Put("/t/Subscriptions/s", SubscriptionXml(EntityStatus.ReceiveDisabled));
        Assert.Equal(EntityStatus.ReceiveDisabled, Ns.GetSubscription("t", "s")!.Status);

        Ns.GetTopic("t")!.Status = EntityStatus.Disabled;

        Assert.Contains("<Status>Disabled</Status>",
            await (await _client.GetAsync("/t/Subscriptions/s")).Content.ReadAsStringAsync());
    }

    [Fact]
    public async Task Subscription_SendDisabled_IsRefusedWith400()
    {
        await Put("/t", TopicXml(EntityStatus.Active));

        var response = await Put("/t/Subscriptions/s", SubscriptionXml(EntityStatus.SendDisabled));

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Contains("Entity 'Status' cannot be set to 'SendDisabled' for 'default:Topic:t|s'.",
            WebUtility.HtmlDecode(await response.Content.ReadAsStringAsync()));
        Assert.Null(Ns.GetSubscription("t", "s"));
    }
}
