using CadsBridge.Tests.Component.TestFixtures;
using FluentAssertions;
using System.Net;
using System.Text.Json;

namespace CadsBridge.Tests.Component.Endpoints.Documentation;

public class DocumentationEndpointTests
{
    // CDP API Gateway forwards these requests.
    private static async Task<(HttpResponseMessage Response, string Body)> GetAsync(string route)
    {
        await using var factory = new CadsBridgeWebAppFactory();
        using var client = factory.CreateClient();

        var response = await client.GetAsync(route, TestContext.Current.CancellationToken);
        var body = await response.Content.ReadAsStringAsync(TestContext.Current.CancellationToken);

        return (response, body);
    }

    [Fact]
    public async Task WhenGetDocumentationRequested_ShouldReturnVersionsSummaryPage()
    {
        var (response, body) = await GetAsync("/documentation");

        response.StatusCode.Should().Be(HttpStatusCode.OK);
        response.Content.Headers.ContentType?.MediaType.Should().Be("text/html");
        body.Should().Contain("href=\"/documentation/v1.json\"")
            .And.Contain("href=\"/documentation/v1.yaml\"");
    }

    [Fact]
    public async Task WhenGetDocumentationJsonRequested_ShouldReturnOpenApiDocument()
    {
        var (response, body) = await GetAsync("/documentation/v1.json");

        response.StatusCode.Should().Be(HttpStatusCode.OK);
        response.Content.Headers.ContentType?.MediaType.Should().Be("application/json");

        using var document = JsonDocument.Parse(body);
        document.RootElement.TryGetProperty("openapi", out _).Should().BeTrue();

        var paths = document.RootElement.GetProperty("paths").EnumerateObject().Select(p => p.Name).ToList();
        paths.Should().Contain(["/api/v1/import", "/api/v1/split", "/api/v1/data-seed/import"]);
    }

    [Fact]
    public async Task WhenGetDocumentationYamlRequested_ShouldReturnOpenApiYaml()
    {
        var (response, body) = await GetAsync("/documentation/v1.yaml");

        response.StatusCode.Should().Be(HttpStatusCode.OK);
        response.Content.Headers.ContentType?.MediaType.Should().Contain("yaml");
        body.Should().StartWith("openapi:");
        body.Should().Contain("paths:");
    }
}