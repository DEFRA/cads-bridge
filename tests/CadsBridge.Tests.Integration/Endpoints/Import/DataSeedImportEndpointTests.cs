using CadsBridge.Testing.Support.Constants;
using CadsBridge.Testing.Support.TestFixtures.Containers;
using FluentAssertions;
using System.Net;

namespace CadsBridge.Tests.Integration.Endpoints.Import;

[Collection("CadsBridgeIntegration"), Trait("Dependence", "testcontainers")]
public class DataSeedImportEndpointTests(ApiContainerFixture apiContainerFixture)
{
    [Fact]
    public async Task GetDataSeedImport_WhenEnabledAndNoSqlFiles_Returns200WithNoFilesMessage()
    {
        var response = await apiContainerFixture.HttpClient!.GetAsync(TestEndpointConstants.DataSeedImportEndpoint, TestContext.Current.CancellationToken);
        response.StatusCode.Should().Be(HttpStatusCode.OK);

        var body = await response.Content.ReadAsStringAsync(TestContext.Current.CancellationToken);
        body.Should().Contain("No data seed files found.");
    }
}