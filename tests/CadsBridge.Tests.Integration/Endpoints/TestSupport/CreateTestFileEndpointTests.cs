using Amazon.S3.Model;
using CadsBridge.Application.DataLoad.Scanning;
using CadsBridge.Application.Extensions;
using CadsBridge.Core.Attributes;
using CadsBridge.Endpoints.TestSupport.Requests;
using CadsBridge.Endpoints.TestSupport.Responses;
using CadsBridge.Infrastructure.Json;
using CadsBridge.Testing.Support.Constants;
using CadsBridge.Testing.Support.TestFixtures.Containers;
using CadsBridge.Testing.Support.Utilities.Assertions;
using CadsBridge.Testing.Support.Utilities.Http;
using FluentAssertions;
using System.Net;
using System.Text.Json;

namespace CadsBridge.Tests.Integration.Endpoints.TestSupport;

[Collection("CadsBridgeIntegration"), Trait("Dependence", "testcontainers")]
public class CreateTestFileEndpointTests(ApiContainerFixture apiContainerFixture)
{
    [Fact]
    public async Task CreateTestFile_WithValidRequest_UploadsFileToExternalS3Bucket()
    {
        var fileName = $"CTSM_CADS_PROD_BULK_ABC_0004_CT_PARTIES_2026-07-10-{new Random().Next(100000, 999999)}.csv";
        var request = new CreateTestFileRequest(fileName, "some test file content", DataSourceType.CtsBulk);
        var content = HttpContentUtility.CreateApplicationJsonAsStringContent(request);

        // Act
        var response = await apiContainerFixture.HttpClient!.PostAsync(
            TestEndpointConstants.FilesUploadTestFilesToExternalS3Endpoint, content, TestContext.Current.CancellationToken);

        // Assert
        response.StatusCode.Should().Be(HttpStatusCode.Created);

        var responseBody = await response.Content.ReadAsStringAsync(TestContext.Current.CancellationToken);
        var uploadResponse = JsonSerializer.Deserialize<CreateTestFileResponse>(responseBody, JsonDefaults.DefaultOptions);

        uploadResponse.Should().NotBeNull();
        uploadResponse!.FileName.Should().Be(fileName);
        uploadResponse.ExternalS3Bucket.Should().Be(TestS3Constants.TestCadsBridgeExternalBucketName);

        var prefix = request.DataSource.GetAttribute<DataSourceTypeInfoAttribute>()!.Prefix;
        var key = $"{prefix}/{fileName}";
        uploadResponse.ExternalS3Key.Should().Be(key);
        uploadResponse.SizeBytes.Should().BeGreaterThan(0);

        await AsyncAssert.WaitForAssertion(async () =>
        {
            var getObjectResponse = await apiContainerFixture.LocalStackFixture.S3Client.GetObjectAsync(
                new GetObjectRequest
                {
                    BucketName = TestS3Constants.TestCadsBridgeExternalBucketName,
                    Key = key
                },
                TestContext.Current.CancellationToken);

            getObjectResponse.Should().NotBeNull();

            getObjectResponse.HttpStatusCode.Should().Be(HttpStatusCode.OK);
            getObjectResponse.ContentLength.Should().BeGreaterThan(0);
        }, 2000, 5);
    }
}