using Reqnroll;

namespace BookOverflow.Tests;

/// <summary>Starts Deployagram, then Kafka and the Schema Registry, once for the test run, and stops them at the end.</summary>
[Binding]
public static class TestRun
{
    public static BookOverflowRunFixture Run { get; } = new BookOverflowRunFixture();

    [BeforeTestRun]
    public static Task StartAsync() => Run.InitializeAsync();

    [AfterTestRun]
    public static Task StopAsync() => Run.DisposeAsync();
}
