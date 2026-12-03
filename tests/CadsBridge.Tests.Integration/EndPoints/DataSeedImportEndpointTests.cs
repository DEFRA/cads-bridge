using CadsBridge.Testing.Support.TestFixtures.Containers;
using FluentAssertions;
using System.Net;

namespace CadsBridge.Tests.Integration.Endpoints;

[Collection("CadsBridgeIntegration"), Trait("Dependence", "testcontainers")]
public class DataSeedImportEndpointTests
{
    [Fact]
    public async Task GetDataSeedImport_WhenDisabled_Returns200WithDisabledMessage()
    {
        await using var fixture = new ApiContainerWithEnvsFixture(new Dictionary<string, string>
        {
            ["EnableDataSeedingImportEndpoints"] = "false"
        });
        await fixture.InitializeAsync();

        var response = await fixture.HttpClient!.GetAsync("api/v1/data-seed/import", TestContext.Current.CancellationToken);

        response.StatusCode.Should().Be(HttpStatusCode.OK);
        var body = await response.Content.ReadAsStringAsync(TestContext.Current.CancellationToken);
        body.Should().Contain("Data seeding import is disabled.");
    }

    [Fact]
    public async Task GetDataSeedImport_WhenEnabledAndNoSqlFiles_Returns200WithNoFilesMessage()
    {
        await using var fixture = new ApiContainerWithEnvsFixture(new Dictionary<string, string>
        {
            ["EnableDataSeedingImportEndpoints"] = "true"
        });
        await fixture.InitializeAsync();

        var response = await fixture.HttpClient!.GetAsync("api/v1/data-seed/import", TestContext.Current.CancellationToken);

        response.StatusCode.Should().Be(HttpStatusCode.OK);
        var body = await response.Content.ReadAsStringAsync(TestContext.Current.CancellationToken);
        body.Should().Contain("No data seed files found.");
    }
}