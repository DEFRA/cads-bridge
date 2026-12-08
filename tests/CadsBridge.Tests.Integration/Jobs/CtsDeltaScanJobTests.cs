using Amazon.S3.Model;
using Amazon.SQS.Model;
using CadsBridge.Application.Messaging.Messages;
using CadsBridge.Infrastructure.Json;
using CadsBridge.Testing.Support.Constants;
using CadsBridge.Testing.Support.TestFixtures.Containers;
using CadsBridge.Testing.Support.Utilities.Assertions;
using FluentAssertions;
using System.Text.Json;

namespace CadsBridge.Tests.Integration.Jobs;

/// <summary>
/// End-to-end integration test for <see cref="CadsBridge.Worker.Jobs.CtsDeltaScanJob"/>.
/// Expected outcome: exactly 2 SQS messages are enqueued (files 4 and 5).
/// </summary>
[Collection("CadsBridgeIntegration"), Trait("Dependence", "testcontainers")]
public class CtsDeltaScanJobTests(ApiContainerFixture apiContainerFixture)
{
    private const string JobTestFileNamePrefix = "CTSM_CADS_PROD";
    private const string CompleteFile = "CTSM_CADS_PROD_DELTA_ABC_0004_CT_PARTIES_2026-01-01-012345.csv";
    private const string FailedFile = "CTSM_CADS_PROD_DELTA_ABC_0005_CT_PARTIES_2026-01-01-012345.csv";
    private const string InvalidFilename = "invalid-filename.csv";
    private const string NewFile = "CTSM_CADS_PROD_DELTA_NEW_0001_CT_ANIMALS_2026-07-31-120000.csv";
    private const string Prefix = "cads/cts/daily/";
    private const string DestinationPrefix = "import/cts/daily";

    [Fact]
    public async Task CtsDeltaScanJob_HappyPath_EnqueuesOnlyValidFilesNotYetCompleted()
    {
        var s3 = apiContainerFixture.LocalStackFixture.S3Client;
        var sqs = apiContainerFixture.LocalStackFixture.SqsClient;
        var externalBucket = TestS3Constants.TestCadsBridgeExternalBucketName;
        var queueUrl = apiContainerFixture.LocalStackFixture.CadsBridgeFifoQueueUrl!;
        var ct = TestContext.Current.CancellationToken;

        // Upload all five test objects to the external bucket.
        foreach (var key in new[] { InvalidFilename, CompleteFile, FailedFile, NewFile })
        {
            await s3.PutObjectAsync(new PutObjectRequest
            {
                BucketName = externalBucket,
                Key = Prefix + key,
                ContentBody = "test"
            }, ct);
        }

        // ── Assert: wait for the Quartz job to fire and enqueue the expected messages ──
        var receivedMessages = new List<CsvDataFileImportMessage>();

        await AsyncAssert.WaitForAssertion(async () =>
        {
            var response = await sqs.ReceiveMessageAsync(new ReceiveMessageRequest
            {
                QueueUrl = queueUrl,
                MaxNumberOfMessages = 10,
                WaitTimeSeconds = 0,
                MessageAttributeNames = ["All"],
                MessageSystemAttributeNames = ["All"]
            }, ct);

            foreach (var sqsMessage in response.Messages)
            {
                var deserialized = JsonSerializer.Deserialize<CsvDataFileImportMessage>(
                    sqsMessage.Body,
                    JsonDefaults.DefaultOptionsWithStringEnumConversion);

                if (deserialized is not null
                    && deserialized.ObjectKey.Contains(JobTestFileNamePrefix)
                    && !receivedMessages.Any(m => m.ObjectKey == deserialized.ObjectKey))
                {
                    receivedMessages.Add(deserialized);
                }
            }

            receivedMessages.Should().HaveCount(2);
        }, backOffMilliSeconds: 5000, attempts: 10);

        // ── Verify the two expected files were enqueued ──
        var enqueuedKeys = receivedMessages.Select(m => m.ObjectKey).ToList();

        enqueuedKeys.Should().Contain(Prefix + FailedFile,
            because: "a Failed file with 0 prior attempts must be re-enqueued");

        enqueuedKeys.Should().Contain(Prefix + NewFile,
            because: "a file with no prior import record must be enqueued for the first time");

        // ── Verify the files that must NOT be enqueued ──
        enqueuedKeys.Should().NotContain(Prefix + CompleteFile,
            because: "a Completed file must be skipped by IsFileValid");

        enqueuedKeys.Should().NotContain(Prefix + InvalidFilename,
            because: "an invalid CTSM filename must be dropped before any CDS API call");

        // ── Verify the bucket and correlation metadata are present ──
        receivedMessages.Should().AllSatisfy(m =>
        {
            m.Bucket.Should().Be(externalBucket);
            m.DestinationPrefix.Should().Be(DestinationPrefix);
            m.CorrelationId.Should().NotBeNullOrWhiteSpace();
            m.Etag.Should().NotBeNullOrWhiteSpace();
            m.DiscoveredAtUtc.Should().BeCloseTo(DateTime.UtcNow, precision: TimeSpan.FromMinutes(2));
        });
    }
}