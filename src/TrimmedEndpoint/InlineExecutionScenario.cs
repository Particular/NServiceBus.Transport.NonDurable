using System.Text.Json;
using System.Text.Json.Serialization;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

static class InlineExecutionScenario
{
    public static async Task<bool> Run(CancellationToken cancellationToken = default)
    {
        await using var broker = new NonDurableBroker();

        var configuration = new EndpointConfiguration("TrimmedEndpoint.InlineExecution");
        configuration.AssemblyScanner().Disable = true;
        configuration.UseSerialization<SystemJsonSerializer>().Options(new JsonSerializerOptions
        {
            TypeInfoResolver = InlineExecutionJsonContext.Default
        });
        configuration.UseTransport(new NonDurableTransport(new NonDurableTransportOptions(broker)
        {
            InlineExecution = new InlineExecutionOptions()
        }));
        configuration.AddHandler<InlineCommandHandler>();

        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddNServiceBusEndpoint(configuration);
        using var host = builder.Build();
        await host.StartAsync(cancellationToken);
        bool handledBeforeSendCompleted;
        try
        {
            var session = host.Services.GetRequiredService<IMessageSession>();
            await session.SendLocal<InlineCommand>(new InlineCommand(), cancellationToken);
            // Inline execution completes the local send only after the handler ran, so no wait is needed.
            handledBeforeSendCompleted = InlineCommandHandler.Invoked;
        }
        finally
        {
            await host.StopAsync(cancellationToken);
        }

        if (!handledBeforeSendCompleted)
        {
            Console.Error.WriteLine("The local send completed before the inline handler ran.");
            return false;
        }

        Console.WriteLine("INLINE-EXECUTION-SUCCESS");
        return true;
    }
}

[Handler]
public class InlineCommandHandler : IHandleMessages<InlineCommand>
{
    public static bool Invoked;

    public Task Handle(InlineCommand message, IMessageHandlerContext context)
    {
        Invoked = true;
        return Task.CompletedTask;
    }
}

public class InlineCommand : ICommand;

[JsonSerializable(typeof(InlineCommand))]
public partial class InlineExecutionJsonContext : JsonSerializerContext
{
}
