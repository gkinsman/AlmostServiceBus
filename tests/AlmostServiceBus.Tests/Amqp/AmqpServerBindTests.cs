using System.Net;
using System.Net.NetworkInformation;
using AlmostServiceBus.Core.Amqp;
using AlmostServiceBus.Core.Broker;
using AlmostServiceBus.Core.Hosting;

namespace AlmostServiceBus.Tests.Amqp;

public class AmqpServerBindTests
{
    [Fact]
    public void Start_WithLocalhost_ListensOnLoopbackOnly()
    {
        var port = EmulatorInfrastructure.GetFreePort();
        using var server = new AmqpServer(new AmqpServerOptions { Host = "localhost", Port = port }, new NamespaceRegistry());
        server.Start();

        var listeners = IPGlobalProperties.GetIPGlobalProperties()
            .GetActiveTcpListeners()
            .Where(e => e.Port == port)
            .ToList();

        Assert.NotEmpty(listeners);
        Assert.All(listeners, e => Assert.True(IPAddress.IsLoopback(e.Address), $"AMQP listener bound to {e}"));
    }
}
