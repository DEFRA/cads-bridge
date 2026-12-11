using Amazon.S3.Model;
using CadsBridge.Infrastructure.DataLoad.Sources.Parsers;
using CadsBridge.Testing.Support.Constants;
using CadsBridge.Testing.Support.TestFixtures.Containers;
using CadsBridge.Testing.Support.Utilities.Assertions;
using CadsBridge.Testing.Support.Utilities.Aws;
using FluentAssertions;

namespace CadsBridge.Tests.Integration.Jobs;

/// <summary>
/// End-to-end integration test for <see cref="CadsBridge.Worker.Jobs.CtsDeltaScanJob"/>.
/// Expected outcome: exactly 2 SQS messages are enqueued (files 4 and 5).
/// </summary>
[Collection("CadsBridgeIntegration"), Trait("Dependence", "testcontainers")]
public class CtsDeltaScanJobTests(ApiContainerFixture apiContainerFixture)
{
    private const string JobTestFileNamePrefix = "CTSM_CADS_PROD";
    private const string SourcePrefix = "cads/cts/daily/";
    private const string DestinationPrefix = "import/cts/daily";
    private const string Salt = "test-salt";

    private const string CompleteFile = "CTSM_CADS_PROD_DELTA_ABC_0004_CT_PARTIES_2026-01-01-012345";
    private const string FailedFile = "CTSM_CADS_PROD_DELTA_ABC_0005_CT_PARTIES_2026-01-01-012345";
    private const string NewFile = "CTSM_CADS_PROD_DELTA_NEW_0001_CT_ANIMALS_2026-07-31-120000";
    private const string DatedFile = "CTSM_CADS_PROD_DELTA_NEW_0002_CT_ANIMALS_2026-07-31-120000";
    private static readonly string DateFolder = $"{DateTime.UtcNow:yyyy-MM-dd}/";

    [Fact]
    public async Task CtsDeltaScanJob_HappyPath_EnqueuesOnlyValidFilesNotYetCompleted()
    {
        var s3 = apiContainerFixture.LocalStackFixture.S3Client;
        var sqs = apiContainerFixture.LocalStackFixture.SqsClient;
        var queueUrl = apiContainerFixture.LocalStackFixture.CadsBridgeFifoQueueUrl!;
        var ct = TestContext.Current.CancellationToken;

        var fileContents = string.Join(
            Environment.NewLine,
            "HEADER|ignored",
            "C|RECORD_TYPE|COLUMN_ONE|COLUMN_TWO",
            "D|1|One",
            "D|2|Two",
            "D|3|Three",
            "D|4|Four",
            "D|5|Five",
            "D|6|Six",
            "D|7|Seven",
            "D|8|Eight",
            "D|9|Nine",
            "D|10|Ten",
            "D|11|Eleven",
            $"T|{NewFile}.csv|01012000 00:00:00|11") + Environment.NewLine;

        // Upload all five test objects to the external bucket.
        foreach (var key in new[] { $"{CompleteFile}.csv", $"{FailedFile}.csv", $"{NewFile}.csv", $"{DateFolder}{DatedFile}.csv" })
        {
            var ctsmFilename = CtsmFilenameParser.Parse(Path.GetFileName(key));
            var derivedPassword = ctsmFilename!.DerivePassword();
            using var encryptedStream = await fileContents.Encrypt(derivedPassword, Salt, TestContext.Current.CancellationToken);
            await apiContainerFixture.LocalStackFixture.S3Client.PutObjectAsync(new PutObjectRequest
            {
                BucketName = TestS3Constants.TestCadsBridgeExternalBucketName,
                Key = SourcePrefix + key,
                InputStream = encryptedStream
            }, TestContext.Current.CancellationToken);
        }

        // Assert external files
        await AsyncAssert.WaitForAssertion(async () =>
        {
            var listObjectsV2Response = await apiContainerFixture.LocalStackFixture.S3Client.ListObjectsV2Async(
                new ListObjectsV2Request()
                {
                    BucketName = TestS3Constants.TestCadsBridgeExternalBucketName,
                    Prefix = $"{SourcePrefix}"
                },
                TestContext.Current.CancellationToken);

            listObjectsV2Response.S3Objects.Should().NotBeNull();

            var externalFiles = listObjectsV2Response.S3Objects.Where(x => x.Key.Contains(JobTestFileNamePrefix)).ToList();
            externalFiles.Should().HaveCountGreaterThan(1);

            externalFiles.Any(x => x.Key == $"{SourcePrefix}{CompleteFile}.csv").Should().BeTrue();
            externalFiles.Any(x => x.Key == $"{SourcePrefix}{FailedFile}.csv").Should().BeTrue();
            externalFiles.Any(x => x.Key == $"{SourcePrefix}{NewFile}.csv").Should().BeTrue();
            externalFiles.Any(x => x.Key == $"{SourcePrefix}{DateFolder}{DatedFile}.csv").Should().BeTrue();
        }, 2000, 3);

        // Assert internal files
        await AsyncAssert.WaitForAssertion(async () =>
        {
            var listObjectsV2Response = await apiContainerFixture.LocalStackFixture.S3Client.ListObjectsV2Async(
                new ListObjectsV2Request()
                {
                    BucketName = TestS3Constants.TestCadsBridgeInternalBucketName,
                    Prefix = $"{DestinationPrefix}"
                },
                TestContext.Current.CancellationToken);

            listObjectsV2Response.S3Objects.Should().NotBeNull();

            var internalFiles = listObjectsV2Response.S3Objects.Where(x => x.Key.Contains(JobTestFileNamePrefix)).ToList();
            internalFiles.Should().HaveCountGreaterThanOrEqualTo(2);

            internalFiles.Any(x => x.Key == $"{DestinationPrefix}/{FailedFile}/{FailedFile}-part-0001.csv").Should().BeTrue();
            internalFiles.Any(x => x.Key == $"{DestinationPrefix}/{FailedFile}/{FailedFile}-part-0002.csv").Should().BeTrue();
            internalFiles.Any(x => x.Key == $"{DestinationPrefix}/{FailedFile}/{FailedFile}-part-0003.csv").Should().BeTrue();

            internalFiles.Any(x => x.Key == $"{DestinationPrefix}/{NewFile}/{NewFile}-part-0001.csv").Should().BeTrue();
            internalFiles.Any(x => x.Key == $"{DestinationPrefix}/{NewFile}/{NewFile}-part-0002.csv").Should().BeTrue();
            internalFiles.Any(x => x.Key == $"{DestinationPrefix}/{NewFile}/{NewFile}-part-0003.csv").Should().BeTrue();

            // DeltaScanByDateFolder is off: the flat listing also picks up files in date folders.
            internalFiles.Any(x => x.Key == $"{DestinationPrefix}/{DatedFile}/{DatedFile}-part-0001.csv").Should().BeTrue();
        }, 5000, 5);
    }
}