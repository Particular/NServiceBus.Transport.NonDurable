namespace NServiceBus.Transport.NonDurable.Tests.Design;

using NUnit.Framework;

// Fails on purpose when the transport is updated to NServiceBus Core 11.
// Up to Core 10, the incoming message span is a child of the Activity that the transport puts in the
// receive ContextBag. Core 11 no longer reads this Activity: it uses Activity.Current, which
// InlineExecutionRunner already sets to the process span. If nothing fails, the ContextBag code stays as dead code.
[TestFixture]
public class When_updating_to_core_11
{
    [Test]
    public void Should_remove_the_transport_span_from_the_ContextBag()
    {
        var coreMajorVersion = typeof(IMessage).Assembly.GetName().Version!.Major;

        Assert.That(coreMajorVersion, Is.LessThan(11),
            "Core 11 no longer reads the transport Activity from the ContextBag. " +
            "Remove contextBag.Set(transportActivity!) in InlineExecutionRunner, then delete this test.");
    }
}
