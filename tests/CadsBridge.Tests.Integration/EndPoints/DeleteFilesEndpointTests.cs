using Amazon.S3.Model;
using CadsBridge.Application.DataLoad.Scanning;
using CadsBridge.Endpoints.Requests;
using CadsBridge.Endpoints.Testing.Models;
using CadsBridge.Infrastructure.Json;
using CadsBridge.Testing.Support.Constants;
using CadsBridge.Testing.Support.TestFixtures.Containers;
using CadsBridge.Testing.Support.Utilities.Assertions;
using CadsBridge.Testing.Support.Utilities.Http;
using FluentAssertions;
using System.Net;
using System.Text;
using System.Text.Json;

namespace CadsBridge.Tests.Integration.Endpoints;

[Collection("CadsBridgeIntegration"), Trait("Dependence", "testcontainers")]
public class DeleteFilesEndpointTests(ApiContainerFixture apiContainerFixture)
{
    private const string Route = "/api/v1/test-support/files";
    private const string ExternalBucket = TestS3Constants.TestCadsBridgeExternalBucketName;
    private const string InternalBucket = TestS3Constants.TestCadsBridgeInternalBucketName;

    // DataLoad__SplitValue is 5 in the container, so 11 records split into 3 parts.
    private const int RecordCount = 11;

    [Fact]
    public async Task DeleteFiles_AfterUploadAndSplit_RemovesExternalObjectAndEveryPart()
    {
        var fileName = NewE2eFileName();
        var stem = Path.GetFileNameWithoutExtension(fileName);
        var externalKey = $"cads/cts/bulk/{fileName}";
        string[] partKeys =
        [
            $"import/cts/bulk/{stem}/{stem}-part-0001.csv",
            $"import/cts/bulk/{stem}/{stem}-part-0002.csv",
            $"import/cts/bulk/{stem}/{stem}-part-0003.csv"
        ];

        await UploadAndSplitAsync(fileName, expectedParts: 3);
        (await ExistsAsync(ExternalBucket, externalKey)).Should().BeTrue();

        var result = await DeleteAsync(fileName);

        result.FileName.Should().Be(fileName);
        result.Removed.Should().BeEquivalentTo([externalKey, .. partKeys]);
        (await ExistsAsync(ExternalBucket, externalKey)).Should().BeFalse();
        foreach (var partKey in partKeys)
        {
            (await ExistsAsync(InternalBucket, partKey)).Should().BeFalse();
        }
    }

    [Fact]
    public async Task DeleteFiles_LeavesOtherRunsAndNonE2eObjectsUntouched()
    {
        var fileName = NewE2eFileName();
        var stem = Path.GetFileNameWithoutExtension(fileName);
        var otherRun = stem.Replace("_ETE_BULK_", "_ETE_BULK_X", StringComparison.Ordinal);
        var nonE2e = stem.Replace("CTSM_CADS_ETE_", "CTSM_UKV_PROD_", StringComparison.Ordinal);

        (string Bucket, string Key)[] decoys =
        [
            (ExternalBucket, $"cads/cts/bulk/{otherRun}.csv"),
            (ExternalBucket, $"cads/cts/bulk/{nonE2e}.csv"),
            (ExternalBucket, $"cads/cts/daily/{fileName}"),
            (ExternalBucket, $"cads/cts/bulk/{stem}decoy.csv"),
            (InternalBucket, $"import/cts/bulk/{otherRun}/{otherRun}-part-0001.csv"),
            (InternalBucket, $"import/cts/bulk/{nonE2e}/{nonE2e}-part-0001.csv"),
            (InternalBucket, $"import/cts/bulk/{stem}decoy/{stem}decoy-part-0001.csv"),
            (InternalBucket, $"import/cts/daily/{stem}/{stem}-part-0001.csv"),
            (InternalBucket, $"import/cts/bulk/{stem}/decoy.csv"),
            (InternalBucket, $"import/cts/bulk/{stem}/other-part-0001.csv")
        ];

        await UploadAndSplitAsync(fileName, expectedParts: 3);
        foreach (var (bucket, key) in decoys)
        {
            await PutAsync(bucket, key);
        }

        var result = await DeleteAsync(fileName);

        result.Removed.Should().HaveCount(4);
        foreach (var (bucket, key) in decoys)
        {
            (await ExistsAsync(bucket, key)).Should().BeTrue($"{bucket}/{key} belongs to another run or is not e2e");
        }
    }

    [Fact]
    public async Task DeleteFiles_RunTwice_SecondRunSucceedsWithNothingRemoved()
    {
        var fileName = NewE2eFileName();
        await UploadAndSplitAsync(fileName, expectedParts: 3);

        var first = await DeleteAsync(fileName);
        var second = await DeleteAsync(fileName);

        first.Removed.Should().HaveCount(4);
        second.FileName.Should().Be(fileName);
        second.Removed.Should().BeEmpty();
    }

    [Fact]
    public async Task DeleteFiles_ForNeverUploadedFile_SucceedsWithNothingRemoved()
    {
        var fileName = NewE2eFileName();

        var result = await DeleteAsync(fileName);

        result.FileName.Should().Be(fileName);
        result.Removed.Should().BeEmpty();
    }

    [Fact]
    public async Task DeleteFiles_AfterPartsAlreadyGone_RemovesWhatRemains()
    {
        // Mirrors a retry after an earlier partial run: only some objects are still there.
        var fileName = NewE2eFileName();
        var stem = Path.GetFileNameWithoutExtension(fileName);
        var remainingPart = $"import/cts/bulk/{stem}/{stem}-part-0002.csv";
        await PutAsync(InternalBucket, remainingPart);

        var result = await DeleteAsync(fileName);

        result.Removed.Should().Equal(remainingPart);
        (await ExistsAsync(InternalBucket, remainingPart)).Should().BeFalse();
    }

    [Theory]
    [InlineData("not-a-ctsm-file.csv")]
    [InlineData("CTSM_CADS_TEST_FULL_BATCH1_MYTABLE_2026-07-10-120000.csv")]
    [InlineData("CTSM_UKV_PROD_BULK_123456_1_CT_REGISTERED_MOVEMENTS_2026-02-22-074603.csv")]
    [InlineData("import/cts/bulk/CTSM_CADS_ETE_BULK_00001_001_CT_LOCATIONS_2026-07-28-094638.csv")]
    public async Task DeleteFiles_WithBadOrNonE2eFileName_ReturnsBadRequest_AndDeletesNothing(string fileName)
    {
        var sentinel = $"cads/cts/bulk/{Path.GetFileName(fileName)}";
        await PutAsync(ExternalBucket, sentinel);

        var response = await apiContainerFixture.HttpClient!.DeleteAsync(
            $"{Route}?fileName={Uri.EscapeDataString(fileName)}", TestContext.Current.CancellationToken);

        response.StatusCode.Should().Be(HttpStatusCode.BadRequest);
        (await ExistsAsync(ExternalBucket, sentinel)).Should().BeTrue();
    }

    [Fact]
    public async Task DeleteFiles_WithoutCredentials_ReturnsUnauthorized()
    {
        using var client = new HttpClient { BaseAddress = apiContainerFixture.HttpClient!.BaseAddress };

        var response = await client.DeleteAsync(
            $"{Route}?fileName={NewE2eFileName()}", TestContext.Current.CancellationToken);

        response.StatusCode.Should().Be(HttpStatusCode.Unauthorized);
    }

    [Fact]
    public async Task DeleteFiles_WhenExternalBucketIsNotTheSimulatedBucket_RefusesAndDeletesNothing()
    {
        await using var fixture = new ApiContainerWithEnvsFixture(new Dictionary<string, string>
        {
            ["TestSupport__SimulatedExternalBucketName"] = "some-other-simulated-bucket"
        });
        await fixture.InitializeAsync();

        var fileName = NewE2eFileName();
        var externalKey = $"cads/cts/bulk/{fileName}";
        await fixture.LocalStackFixture.S3Client.PutObjectAsync(new PutObjectRequest
        {
            BucketName = ExternalBucket,
            Key = externalKey,
            ContentBody = "e2e"
        }, TestContext.Current.CancellationToken);

        var response = await fixture.HttpClient!.DeleteAsync(
            $"{Route}?fileName={fileName}", TestContext.Current.CancellationToken);

        response.StatusCode.Should().Be(HttpStatusCode.InternalServerError);
        (await response.Content.ReadAsStringAsync(TestContext.Current.CancellationToken))
            .Should().Contain("not the simulated e2e bucket");

        var listing = await fixture.LocalStackFixture.S3Client.ListObjectsV2Async(
            new ListObjectsV2Request { BucketName = ExternalBucket, Prefix = externalKey },
            TestContext.Current.CancellationToken);
        listing.S3Objects.Should().ContainSingle(o => o.Key == externalKey);
    }

    [Fact]
    public async Task DeleteFiles_WithFlagOff_ReturnsNotFound()
    {
        await using var fixture = new ApiContainerWithEnvsFixture(new Dictionary<string, string>
        {
            ["EnableTestSupportEndpoints"] = "false"
        });
        await fixture.InitializeAsync();

        var response = await fixture.HttpClient!.DeleteAsync(
            $"{Route}?fileName={NewE2eFileName()}", TestContext.Current.CancellationToken);

        response.StatusCode.Should().Be(HttpStatusCode.NotFound);
    }

    private static string NewE2eFileName() =>
        $"CTSM_CADS_ETE_BULK_{Random.Shared.Next(1, 99999):D5}_001_CT_LOCATIONS_{DateTime.UtcNow:yyyy-MM-dd-HHmmss}.csv";

    private static string BuildFile(string fileName, int records)
    {
        var builder = new StringBuilder();
        builder.Append("HEADER|ignored\n");
        builder.Append("C|RECORD_TYPE|COLUMN_ONE|COLUMN_TWO\n");
        for (var i = 1; i <= records; i++)
        {
            builder.Append($"D|{i}|Value {i}\n");
        }

        builder.Append($"T|{fileName}|01012000 00:00:00|{records}\n");
        return builder.ToString();
    }

    private async Task UploadAndSplitAsync(string fileName, int expectedParts)
    {
        var client = apiContainerFixture.HttpClient!;

        var upload = await client.PostAsync(
            Route,
            HttpContentUtility.CreateApplicationJsonAsStringContent(
                new CreateTestFileRequest(fileName, BuildFile(fileName, RecordCount), DataSourceType.CtsBulk)),
            TestContext.Current.CancellationToken);
        upload.StatusCode.Should().Be(HttpStatusCode.Created);

        var import = await client.PostAsync(
            "import",
            HttpContentUtility.CreateApplicationJsonAsStringContent(
                new CsvDataFileImportRequest([new CsvDataFileImportRequestItem($"cads/cts/bulk/{fileName}")])),
            TestContext.Current.CancellationToken);
        import.StatusCode.Should().Be(HttpStatusCode.OK);

        // Wait for the real Bridge discovery and split to write every part.
        await AsyncAssert.WaitForAssertion(async () =>
        {
            var response = await client.GetAsync(
                $"/api/v1/test-support/internal-files?fileName={Uri.EscapeDataString(fileName)}",
                TestContext.Current.CancellationToken);
            var body = await response.Content.ReadAsStringAsync(TestContext.Current.CancellationToken);
            var chunks = JsonSerializer.Deserialize<GetInternalFilesResponse>(body, JsonDefaults.DefaultOptions)!;
            chunks.Chunks.Should().HaveCount(expectedParts);
        }, backOffMilliSeconds: 500, attempts: 30);
    }

    private async Task<DeleteFilesResponse> DeleteAsync(string fileName)
    {
        var response = await apiContainerFixture.HttpClient!.DeleteAsync(
            $"{Route}?fileName={Uri.EscapeDataString(fileName)}", TestContext.Current.CancellationToken);

        var body = await response.Content.ReadAsStringAsync(TestContext.Current.CancellationToken);
        response.StatusCode.Should().Be(HttpStatusCode.OK, body);

        return JsonSerializer.Deserialize<DeleteFilesResponse>(body, JsonDefaults.DefaultOptions)!;
    }

    private async Task PutAsync(string bucket, string key) =>
        await apiContainerFixture.LocalStackFixture.S3Client.PutObjectAsync(new PutObjectRequest
        {
            BucketName = bucket,
            Key = key,
            ContentBody = "record_type|decoy\nD|1|decoy\n"
        }, TestContext.Current.CancellationToken);

    private async Task<bool> ExistsAsync(string bucket, string key)
    {
        var listing = await apiContainerFixture.LocalStackFixture.S3Client.ListObjectsV2Async(
            new ListObjectsV2Request { BucketName = bucket, Prefix = key },
            TestContext.Current.CancellationToken);

        return (listing.S3Objects ?? []).Any(o => o.Key == key);
    }
}
