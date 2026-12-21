using System.Text.Json;
using System.Text.Json.Serialization;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

// The subscriber subscribes only to the interface, so delivery shows that the dispatcher resolved the published type's interfaces.
static class PublishSubscribeScenario
{
    public static async Task<bool> Run(CancellationToken cancellationToken = default)
    {
        await using var broker = new NonDurableBroker();

        var subscriberConfiguration = CreateConfiguration("TrimmedEndpoint.Subscriber", broker);
        subscriberConfiguration.AddHandler<OrderShippedSubscriber>();
        subscriberConfiguration.AddMessageType<OrderShipped>();

        var publisherConfiguration = CreateConfiguration("TrimmedEndpoint.Publisher", broker);
        publisherConfiguration.AddMessageType<OrderShipped>();

        using var subscriber = await StartHost(subscriberConfiguration, cancellationToken);
        using var publisher = await StartHost(publisherConfiguration, cancellationToken);
        try
        {
            var session = publisher.Services.GetRequiredService<IMessageSession>();
            await session.Publish<OrderShipped>(new OrderShipped { OrderId = "order-1" }, cancellationToken);

            for (var i = 0; i < 150 && OrderShippedSubscriber.Received == 0; i++)
            {
                await Task.Delay(100, cancellationToken);
            }
        }
        finally
        {
            await publisher.StopAsync(cancellationToken);
            await subscriber.StopAsync(cancellationToken);
        }

        if (OrderShippedSubscriber.Received != 1 || !OrderShippedSubscriber.ReceivedConcreteType)
        {
            Console.Error.WriteLine($"OrderShippedReceived={OrderShippedSubscriber.Received} ReceivedConcreteType={OrderShippedSubscriber.ReceivedConcreteType}");
            return false;
        }

        Console.WriteLine("PUBLISH-SUBSCRIBE-SUCCESS");
        return true;
    }

    static async Task<IHost> StartHost(EndpointConfiguration configuration, CancellationToken cancellationToken)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddNServiceBusEndpoint(configuration);
        var host = builder.Build();
        await host.StartAsync(cancellationToken);
        return host;
    }

    static EndpointConfiguration CreateConfiguration(string endpointName, NonDurableBroker broker)
    {
        var configuration = new EndpointConfiguration(endpointName);
        configuration.AssemblyScanner().Disable = true;
        configuration.UseSerialization<SystemJsonSerializer>().Options(new JsonSerializerOptions
        {
            TypeInfoResolver = PublishSubscribeJsonContext.Default
        });
        configuration.UseTransport(new NonDurableTransport(new NonDurableTransportOptions(broker)));
        return configuration;
    }
}

[Handler]
public class OrderShippedSubscriber : IHandleMessages<IOrderShipped>
{
    static int received;

    public static int Received => Volatile.Read(ref received);

    public static bool ReceivedConcreteType;

    public Task Handle(IOrderShipped message, IMessageHandlerContext context)
    {
        ReceivedConcreteType = message is OrderShipped { OrderId: "order-1" };
        Interlocked.Increment(ref received);
        return Task.CompletedTask;
    }
}

public interface IOrderShipped : IEvent
{
    string OrderId { get; }
}

public class OrderShipped : IOrderShipped
{
    public string OrderId { get; set; } = string.Empty;
}

[JsonSerializable(typeof(OrderShipped))]
public partial class PublishSubscribeJsonContext : JsonSerializerContext
{
}
