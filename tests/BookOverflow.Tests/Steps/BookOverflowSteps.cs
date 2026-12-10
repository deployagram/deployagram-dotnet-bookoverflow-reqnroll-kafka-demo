using System.Net;
using System.Text.Json;
using Avro.Generic;
using Confluent.Kafka;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;
using Reqnroll;
using WireMock.RequestBuilders;
using WireMock.ResponseBuilders;
using WireMock.Server;
using Xunit;

namespace BookOverflow.Tests.Steps;

[Binding]
public sealed class BookOverflowSteps
{
    private const string BookJson = """{"name":"Refactoring","edition":"1st","format":"paperback","authors":["Fowler Martin","Beck Kent"]}""";

    private readonly WireMockServer classicBooks = WireMockServer.Start();
    private int responseStatus;
    private string responseBody = string.Empty;

    [AfterScenario]
    public void StopClassicBooks() => classicBooks.Stop();

    // Given: ClassicBooks has a book. The application's call to it must ask for JSON.
    [Given("ClassicBooks has the book \"Refactoring\"")]
    public void GivenClassicBooksHasTheBook()
    {
        classicBooks
            .Given(Request.Create().WithPath("/ClassicBooks/random").WithHeader("Accept", "application/json").UsingGet())
            .RespondWith(Response.Create().WithStatusCode(200).WithHeader("Content-Type", "application/json").WithBody(BookJson));
    }

    // When: a reader asks BookOverflow over HTTP for a suggestion for their email.
    [When("a reader asks BookOverflow for a suggestion")]
    public async Task WhenAReaderAsksBookOverflowForASuggestion()
    {
        await using var app = await BookOverflowTestServer.StartAsync(new Uri(classicBooks.Url!));
        var url = new Uri($"{app.Url}BookOverflow/suggestion?email={Uri.EscapeDataString(BookOverflowEnvironment.Email)}");
        using var http = new HttpClient();
        using var response = await http.GetAsync(url);
        responseStatus = (int)response.StatusCode;
        responseBody = await response.Content.ReadAsStringAsync();
    }

    // Then: the reader gets the book back, as JSON.
    [Then("the reader is given the book \"Refactoring\" as JSON")]
    public void ThenTheReaderIsGivenTheBookAsJson()
    {
        Assert.Equal((int)HttpStatusCode.OK, responseStatus);
        Assert.Equal(JsonDocument.Parse(BookJson).RootElement.ToString(), JsonDocument.Parse(responseBody).RootElement.ToString());
    }

    // Then: the suggestion for the reader is on the topic, as an Avro message.
    [Then("the suggestion is published to SuppliedSuggestionsTopic")]
    public void ThenTheSuggestionIsPublishedToSuppliedSuggestionsTopic()
    {
        var kafka = TestRun.Kafka;
        using var registry = new CachedSchemaRegistryClient(new SchemaRegistryConfig { Url = kafka.SchemaRegistryUrl });
        using var consumer = new ConsumerBuilder<string, byte[]>(new ConsumerConfig
            {
                BootstrapServers = kafka.BootstrapServers,
                GroupId = "bookoverflow-test-" + Guid.NewGuid(),
                AutoOffsetReset = AutoOffsetReset.Earliest,
            })
            .Build();
        consumer.Subscribe(BookOverflowEnvironment.Topic);
        var result = consumer.Consume(TimeSpan.FromSeconds(20));
        Assert.NotNull(result);

        var deserializer = new AvroDeserializer<GenericRecord>(registry);
        var value = deserializer.DeserializeAsync(result!.Message.Value, false, new SerializationContext(MessageComponentType.Value, BookOverflowEnvironment.Topic)).GetAwaiter().GetResult();
        Assert.Equal(BookOverflowEnvironment.Email, value["email"]);
        var suggestion = (GenericRecord)value["suggestion"];
        Assert.Equal("Refactoring", suggestion["name"]);
        Assert.Equal("1st", suggestion["edition"]);
        Assert.Equal("paperback", suggestion["format"]);
    }
}
