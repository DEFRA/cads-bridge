using Amazon.S3;
using Amazon.S3.Model;
using CadsBridge.Application.TestSupport.Models;
using CadsBridge.Application.TestSupport.Services;
using CadsBridge.Infrastructure.Storage.Clients;
using CadsBridge.Testing.Support.Constants;
using CadsBridge.Testing.Support.Utilities.Http;
using CadsBridge.Tests.Component.TestFixtures;
using FluentAssertions;
using Moq;
using System.Net;
using System.Text.Json;

namespace CadsBridge.Tests.Component.Endpoints.TestSupport;

public class DeleteFilesEndpointTests
{
    private const string Route = TestEndpointConstants.FilesDeleteFilesEndpoint;

    private const string FileName = "CTSM_CADS_ETE_BULK_00001_001_CT_LOCATIONS_2026-07-28-094638.csv";
    private const string Stem = "CTSM_CADS_ETE_BULK_00001_001_CT_LOCATIONS_2026-07-28-094638";
    private const string ExternalKey = $"cads/cts/bulk/{FileName}";
    private const string ChunkPrefix = $"import/cts/bulk/{Stem}/";

    private static readonly Dictionary<string, string?> s_flagOn = new() { ["EnableTestSupportEndpoints"] = "true" };

    private static string ChunkKey(int chunkNo) => $"{ChunkPrefix}{Stem}-part-{chunkNo:D4}.csv";

    [Fact]
    public async Task DeleteFiles_ReturnsRemovedKeysInCamelCaseContract()
    {
        var internalFileManagementService = new Mock<ITestFileManagementService<InternalStorageClient>>();
        internalFileManagementService.Setup(x => x.DeleteInternalFilesAsync(FileName, It.IsAny<CancellationToken>()))
            .ReturnsAsync(new DeleteS3FileResult(FileName, [ChunkKey(1)]));

        var externalFileManagementService = new Mock<ITestFileManagementService<ExternalStorageClient>>();
        externalFileManagementService.Setup(x => x.DeleteExternalFilesAsync(FileName, It.IsAny<CancellationToken>()))
            .ReturnsAsync(new DeleteS3FileResult(FileName, [ExternalKey]));

        await using var factory = new CadsBridgeWebAppFactory(s_flagOn);
        factory.OverrideServiceAsTransient(internalFileManagementService.Object);
        factory.OverrideServiceAsTransient(externalFileManagementService.Object);

        var client = factory.CreateClient().AddBasicTestApiKey();

        var response = await client.DeleteAsync($"{Route}?fileName={FileName}", TestContext.Current.CancellationToken);

        response.StatusCode.Should().Be(HttpStatusCode.OK);

        using var body = JsonDocument.Parse(await response.Content.ReadAsStringAsync(TestContext.Current.CancellationToken));
        body.RootElement.GetProperty("fileName").GetString().Should().Be(FileName);
        body.RootElement.GetProperty("removed").EnumerateArray().Select(e => e.GetString())
            .Should().Equal(ExternalKey, ChunkKey(1));
    }

    [Fact]
    public async Task DeleteFiles_WithNoInternalParts_DeletesOnlyTheExternalObject()
    {
        await using var factory = new CadsBridgeWebAppFactory(s_flagOn);
        var client = factory.CreateClient().AddBasicTestApiKey();
        SetupExternalObjectExists(factory);

        var response = await client.DeleteAsync($"{Route}?fileName={FileName}", TestContext.Current.CancellationToken);

        response.StatusCode.Should().Be(HttpStatusCode.OK);

        using var body = JsonDocument.Parse(await response.Content.ReadAsStringAsync(TestContext.Current.CancellationToken));
        body.RootElement.GetProperty("fileName").GetString().Should().Be(FileName);
        body.RootElement.GetProperty("removed").EnumerateArray().Select(e => e.GetString())
            .Should().Equal(ExternalKey);
        factory.AmazonS3Mock.Verify(
            x => x.DeleteObjectAsync(TestS3Constants.TestCadsBridgeExternalBucketName, ExternalKey, It.IsAny<CancellationToken>()), Times.Once);
        factory.AmazonS3Mock.Verify(
            x => x.DeleteObjectAsync(TestS3Constants.TestCadsBridgeInternalBucketName, It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task DeleteFiles_DeletesExternalObjectAndOnlyThisFilesParts()
    {
        await using var factory = new CadsBridgeWebAppFactory(s_flagOn);
        var client = factory.CreateClient().AddBasicTestApiKey();
        SetupListing(factory, ChunkKey(1), ChunkKey(2), $"{ChunkPrefix}other-part-0001.csv");
        SetupExternalObjectExists(factory);

        var response = await client.DeleteAsync($"{Route}?fileName={FileName}", TestContext.Current.CancellationToken);

        response.StatusCode.Should().Be(HttpStatusCode.OK);
        using var body = JsonDocument.Parse(await response.Content.ReadAsStringAsync(TestContext.Current.CancellationToken));
        body.RootElement.GetProperty("removed").EnumerateArray().Select(e => e.GetString())
            .Should().Equal(ExternalKey, ChunkKey(1), ChunkKey(2));
        factory.AmazonS3Mock.Verify(
            x => x.DeleteObjectAsync(TestS3Constants.TestCadsBridgeInternalBucketName, It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Exactly(2));
    }

    [Fact]
    public async Task DeleteFiles_WhenOneDeleteFails_ReturnsOkListingOnlyRemovedKeys()
    {
        await using var factory = new CadsBridgeWebAppFactory(s_flagOn);
        var client = factory.CreateClient().AddBasicTestApiKey();
        SetupListing(factory, ChunkKey(1), ChunkKey(2));
        SetupExternalObjectExists(factory);
        factory.AmazonS3Mock
            .Setup(x => x.DeleteObjectAsync(TestS3Constants.TestCadsBridgeInternalBucketName, ChunkKey(2), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new AmazonS3Exception("boom") { StatusCode = HttpStatusCode.InternalServerError });

        var response = await client.DeleteAsync($"{Route}?fileName={FileName}", TestContext.Current.CancellationToken);

        response.StatusCode.Should().Be(HttpStatusCode.OK);
        using var body = JsonDocument.Parse(await response.Content.ReadAsStringAsync(TestContext.Current.CancellationToken));
        body.RootElement.GetProperty("removed").EnumerateArray().Select(e => e.GetString())
            .Should().Equal(ExternalKey, ChunkKey(1));
    }

    [Theory]
    [InlineData("")]
    [InlineData("?fileName=")]
    [InlineData("?fileName=not-a-ctsm-file.csv")]
    [InlineData("?fileName=CTSM_UKV_PROD_BULK_123456_1_CT_REGISTERED_MOVEMENTS_2026-02-22-074603.csv")]
    public async Task DeleteFiles_WithBadOrNonE2eFileName_ReturnsBadRequest_AndDeletesNothing(string query)
    {
        var service = new Mock<ITestFileManagementService<InternalStorageClient>>();

        await using var factory = new CadsBridgeWebAppFactory(s_flagOn);
        factory.OverrideServiceAsTransient(service.Object);
        var client = factory.CreateClient().AddBasicTestApiKey();

        var response = await client.DeleteAsync($"{Route}{query}", TestContext.Current.CancellationToken);

        response.StatusCode.Should().Be(HttpStatusCode.BadRequest);
        service.VerifyNoOtherCalls();
    }

    [Fact]
    public async Task DeleteFiles_WithoutCredentials_ReturnsUnauthorized()
    {
        await using var factory = new CadsBridgeWebAppFactory(s_flagOn);
        var client = factory.CreateClient();

        var response = await client.DeleteAsync($"{Route}?fileName={FileName}", TestContext.Current.CancellationToken);

        response.StatusCode.Should().Be(HttpStatusCode.Unauthorized);
    }

    [Fact]
    public async Task DeleteFiles_WithFlagOff_ReturnsNotFound()
    {
        await using var factory = new CadsBridgeWebAppFactory(new Dictionary<string, string?>
        {
            ["EnableTestSupportEndpoints"] = "false"
        });
        var client = factory.CreateClient().AddBasicTestApiKey();

        var response = await client.DeleteAsync($"{Route}?fileName={FileName}", TestContext.Current.CancellationToken);

        response.StatusCode.Should().Be(HttpStatusCode.NotFound);
    }

    private static void SetupExternalObjectExists(CadsBridgeWebAppFactory factory) =>
        factory.AmazonS3Mock
            .Setup(x => x.GetObjectMetadataAsync(TestS3Constants.TestCadsBridgeExternalBucketName, ExternalKey, It.IsAny<CancellationToken>()))
            .ReturnsAsync(new GetObjectMetadataResponse { HttpStatusCode = HttpStatusCode.OK });

    private static void SetupListing(CadsBridgeWebAppFactory factory, params string[] keys) =>
        factory.AmazonS3Mock
            .Setup(x => x.ListObjectsV2Async(
                It.Is<ListObjectsV2Request>(r => r.BucketName == TestS3Constants.TestCadsBridgeInternalBucketName && r.Prefix == ChunkPrefix),
                It.IsAny<CancellationToken>()))
            .ReturnsAsync(new ListObjectsV2Response
            {
                HttpStatusCode = HttpStatusCode.OK,
                S3Objects = [.. keys.Select(k => new S3Object { Key = k })]
            });
}