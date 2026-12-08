using Amazon.S3;
using Amazon.S3.Model;
using CadsBridge.Application.Storage.Abstractions;
using CadsBridge.Infrastructure.DataLoad.Csv.Extensions;
using CadsBridge.Infrastructure.Encryption;
using CadsBridge.Infrastructure.Encryption.Configuration;
using CadsBridge.Infrastructure.Encryption.Providers;
using CadsBridge.Infrastructure.Storage.Abstractions;
using CadsBridge.Infrastructure.Storage.Clients;
using CadsBridge.Infrastructure.Storage.Factories;
using CadsBridge.Infrastructure.TestSupport.Services;
using CadsBridge.Testing.Support.Utilities.Encryption;
using FluentAssertions;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using System.Net;
using System.Text;

namespace CadsBridge.Infrastructure.Tests.Unit.TestSupport.Services;

public class TestFileManagementServiceTests
{
    private const string FileName = "CTSM_CADS_ETE_BULK_00001_001_CT_LOCATIONS_2026-07-28-094638.csv";
    private const string Stem = "CTSM_CADS_ETE_BULK_00001_001_CT_LOCATIONS_2026-07-28-094638";
    private const string ChunkPrefix = $"import/cts/bulk/{Stem}/";

    private static string ChunkKey(int chunkNo) => $"{ChunkPrefix}{Stem}-part-{chunkNo:D4}.csv";

    private const string InternalBucket = "internal-bucket";
    private const string ExternalBucket = "simulated-external-bucket";
    private const string ExternalKey = $"cads/cts/bulk/{FileName}";

    private readonly Dictionary<string, byte[]> _objects = [];

    private readonly Mock<IAmazonS3> _s3InternalMock = new();
    private readonly Mock<IAmazonS3> _s3ExternalMock = new();

    private readonly FileEncryptor _encryptor = new(
        new InMemoryMasterKeyProvider(TestEncryptionKeyProvider.CurrentKeyId, TestEncryptionKeyProvider.Keys));

    public TestFileManagementServiceTests()
    {
        _s3ExternalMock.Reset();

        _s3InternalMock.Reset();
        _s3InternalMock.Setup(x => x.GetObjectAsync(InternalBucket, It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync((string _, string key, CancellationToken _) => new GetObjectResponse
            {
                ResponseStream = new MemoryStream(_objects[key])
            });
    }

    [Fact]
    public async Task ListInternalPartsAsync_ReturnsPartsInFolder_OrderedByChunkNo_AcrossPages()
    {
        _objects[ChunkKey(1)] = Encode(Chunk(5));
        _objects[ChunkKey(2)] = Encode(Chunk(5));
        _objects[ChunkKey(3)] = Encode(Chunk(1));

        SetupListing(
            new ListObjectsV2Response
            {
                HttpStatusCode = HttpStatusCode.OK,
                IsTruncated = true,
                NextContinuationToken = "page-2",
                S3Objects =
                [
                    new S3Object { Key = ChunkKey(3), Size = 30 },
                    new S3Object { Key = $"{ChunkPrefix}unrelated.csv", Size = 1 }
                ]
            },
            new ListObjectsV2Response
            {
                HttpStatusCode = HttpStatusCode.OK,
                S3Objects =
                [
                    new S3Object { Key = ChunkKey(1), Size = 10 },
                    new S3Object { Key = ChunkKey(2), Size = 20 }
                ]
            });

        var sut = CreateSut<InternalStorageClient>(_s3InternalMock.Object, InternalBucket, encryptionEnabled: false);

        var chunks = await sut.ListInternalPartsAsync(FileName, TestContext.Current.CancellationToken);

        chunks.Select(c => c.ChunkNo).Should().Equal(1, 2, 3);
        chunks.Select(c => c.Key).Should().Equal(ChunkKey(1), ChunkKey(2), ChunkKey(3));
        chunks.Select(c => c.SizeBytes).Should().Equal(10, 20, 30);
        chunks.Select(c => c.RecordCount).Should().Equal(5, 5, 1);

        _s3InternalMock.Verify(x => x.ListObjectsV2Async(
            It.Is<ListObjectsV2Request>(r => r.BucketName == InternalBucket && r.Prefix == ChunkPrefix && r.Delimiter == "/"),
            It.IsAny<CancellationToken>()), Times.Exactly(2));
        _s3InternalMock.Verify(x => x.GetObjectAsync(InternalBucket, It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Exactly(3));
    }

    [Fact]
    public async Task ListInternalPartsAsync_WithEncryptionEnabled_DecryptsAndCountsRecords()
    {
        _objects[ChunkKey(1)] = await EncryptAsync(Chunk(3));
        _objects[ChunkKey(2)] = await EncryptAsync(Chunk(2));
        SetupListing(Page(ChunkKey(1), ChunkKey(2)));

        var sut = CreateSut<InternalStorageClient>(_s3InternalMock.Object, InternalBucket, encryptionEnabled: true);

        var chunks = await sut.ListInternalPartsAsync(FileName, TestContext.Current.CancellationToken);

        chunks.Select(c => c.RecordCount).Should().Equal(3, 2);
    }

    [Fact]
    public async Task ListInternalPartsAsync_WithEncryptionEnabled_LargeChunk_StreamsWithoutDeadlock()
    {
        _objects[ChunkKey(1)] = await EncryptAsync(Chunk(50_000));
        SetupListing(Page(ChunkKey(1)));

        var sut = CreateSut<InternalStorageClient>(_s3InternalMock.Object, InternalBucket, encryptionEnabled: true);

        var chunks = await sut.ListInternalPartsAsync(FileName, TestContext.Current.CancellationToken);

        chunks.Single().RecordCount.Should().Be(50_000);
    }

    [Fact]
    public async Task ListInternalPartsAsync_WithEncryptionEnabled_AndUnreadableChunk_Throws()
    {
        _objects[ChunkKey(1)] = Encode(Chunk(3));
        SetupListing(Page(ChunkKey(1)));

        var sut = CreateSut<InternalStorageClient>(_s3InternalMock.Object, InternalBucket, encryptionEnabled: true);

        var act = () => sut.ListInternalPartsAsync(FileName, TestContext.Current.CancellationToken);

        await act.Should().ThrowAsync<Exception>();
    }

    [Fact]
    public async Task ListInternalPartsAsync_WithNoObjects_ReturnsEmpty()
    {
        SetupListing(new ListObjectsV2Response { HttpStatusCode = HttpStatusCode.OK });

        var sut = CreateSut<InternalStorageClient>(_s3InternalMock.Object, InternalBucket, encryptionEnabled: false);

        var chunks = await sut.ListInternalPartsAsync(FileName, TestContext.Current.CancellationToken);

        chunks.Should().BeEmpty();
    }

    [Fact]
    public async Task ListInternalPartsAsync_WithNonE2eFileName_ThrowsFormatException_WithoutCallingS3()
    {
        var sut = CreateSut<InternalStorageClient>(_s3InternalMock.Object, InternalBucket, encryptionEnabled: false);

        var act = () => sut.ListInternalPartsAsync(
            "CTSM_UKV_PROD_BULK_123456_1_CT_REGISTERED_MOVEMENTS_2026-02-22-074603.csv",
            TestContext.Current.CancellationToken);

        await act.Should().ThrowAsync<FormatException>();

        _s3InternalMock.VerifyNoOtherCalls();
    }

    [Theory]
    [InlineData(FileName, $"import/cts/bulk/{Stem}/")]
    [InlineData("CTSM_CADS_ETE_DELTA_00002_001_CT_LOCATIONS_2026-07-28-094638.csv", "import/cts/daily/CTSM_CADS_ETE_DELTA_00002_001_CT_LOCATIONS_2026-07-28-094638/")]
    [InlineData("CTSM_CADS_ETE_BULK_00003_CT_LOCATIONS_2026-07-28-094638.csv", "import/cts/bulk/CTSM_CADS_ETE_BULK_00003_CT_LOCATIONS_2026-07-28-094638/")]
    public void GetPartsFolder_ReturnsSplitFolderForFile(string fileName, string expected)
    {
        TestFileManagementService<InternalStorageClient>.GetPartsFolder(fileName).Should().Be(expected);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData("not-a-ctsm-file.csv")]
    [InlineData("CTSM_UKV_PROD_BULK_123456_1_CT_REGISTERED_MOVEMENTS_2026-02-22-074603.csv")]
    [InlineData("CTSM_CADS_TEST_BULK_00001_001_CT_LOCATIONS_2026-07-28-094638.csv")]
    [InlineData("CTSM_UKV_ETE_BULK_00001_001_CT_LOCATIONS_2026-07-28-094638.csv")]
    [InlineData("CTSM_cads_ete_BULK_00001_001_CT_LOCATIONS_2026-07-28-094638.csv")]
    [InlineData("CTSM_CADS_ETE_FULL_00001_001_CT_LOCATIONS_2026-07-28-094638.csv")]
    [InlineData($"cads/cts/bulk/{FileName}")]
    [InlineData($"..\\{FileName}")]
    [InlineData($"{Stem}/../{FileName}")]
    [InlineData($" {FileName}")]
    public void GetPartsFolder_WithInvalidOrNonE2eName_ThrowsFormatException(string? fileName)
    {
        var act = () => TestFileManagementService<InternalStorageClient>.GetPartsFolder(fileName!);

        act.Should().Throw<FormatException>();
    }

    [Fact]
    public async Task ListInternalPartsAsync_WhenListingFails_Throws()
    {
        SetupListing(new ListObjectsV2Response { HttpStatusCode = HttpStatusCode.InternalServerError });

        var sut = CreateSut<InternalStorageClient>(_s3InternalMock.Object, InternalBucket, encryptionEnabled: false);

        var act = () => sut.ListInternalPartsAsync(FileName, TestContext.Current.CancellationToken);

        await act.Should().ThrowAsync<InvalidOperationException>();
    }

    [Fact]
    public async Task CountDataRecordsAsync_CountsOnlyDRecords()
    {
        var content = string.Join("\r\n",
            "HEADER|ignored",
            "record_type|column_one",
            "D|1|One",
            "",
            "d|lowercase is not a record",
            "DX|not a record",
            "D|2|Two",
            "T|file.csv|01012000 00:00:00|2");

        var bytes = Encoding.UTF8.GetPreamble().Concat(Encoding.UTF8.GetBytes("D|0|Zero\n" + content)).ToArray();

        var count = await TestFileManagementService<InternalStorageClient>.CountDataRecordsAsync(
            new MemoryStream(bytes),
            TestContext.Current.CancellationToken);

        count.Should().Be(3);
    }

    [Fact]
    public async Task ListInternalPartsAsync_IgnoresKeysTheSplitterWouldNotWriteForThisFile()
    {
        _objects[ChunkKey(1)] = Encode(Chunk(1));
        SetupListing(Page(ChunkKey(1), $"{ChunkPrefix}other-part-0001.csv", $"{ChunkPrefix}{Stem}-part-1.csv"));

        var sut = CreateSut<InternalStorageClient>(_s3InternalMock.Object, InternalBucket, encryptionEnabled: false);

        var chunks = await sut.ListInternalPartsAsync(FileName, TestContext.Current.CancellationToken);

        chunks.Select(c => c.Key).Should().Equal(ChunkKey(1));
    }

    [Fact]
    public async Task DeleteInternalFilesAsync_RemovesExternalObjectAndOnlyThisFilesParts()
    {
        SetupListing(Page(ChunkKey(2), ChunkKey(1), $"{ChunkPrefix}unrelated.csv", $"{ChunkPrefix}other-part-0001.csv"));

        var sut = CreateSut<InternalStorageClient>(_s3InternalMock.Object, InternalBucket, encryptionEnabled: false);

        var result = await sut.DeleteInternalFilesAsync(FileName, TestContext.Current.CancellationToken);

        result.Removed.Should().Equal(ChunkKey(1), ChunkKey(2));

        _s3InternalMock.Verify(x => x.DeleteObjectAsync(InternalBucket, ChunkKey(1), It.IsAny<CancellationToken>()), Times.Once);
        _s3InternalMock.Verify(x => x.DeleteObjectAsync(InternalBucket, ChunkKey(2), It.IsAny<CancellationToken>()), Times.Once);
        _s3InternalMock.Verify(x => x.DeleteObjectAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Exactly(2));
        _s3InternalMock.Verify(x => x.ListObjectsV2Async(
            It.Is<ListObjectsV2Request>(r => r.Prefix == ChunkPrefix && r.Delimiter == "/"),
            It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task DeleteExternalFilesAsync_RemovesExternalObjectAndOnlyThisFilesParts()
    {
        SetupExternalExists(true);

        var sut = CreateSut<ExternalStorageClient>(_s3ExternalMock.Object, ExternalBucket, encryptionEnabled: false);

        var result = await sut.DeleteExternalFilesAsync(FileName, TestContext.Current.CancellationToken);

        result.Removed.Should().Equal(ExternalKey);

        _s3ExternalMock.Verify(x => x.DeleteObjectAsync(ExternalBucket, ExternalKey, It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task DeleteInternalFilesAsync_WhenNothingExists_SucceedsWithNothingRemoved()
    {
        SetupExternalExists(false);
        SetupListing(new ListObjectsV2Response { HttpStatusCode = HttpStatusCode.OK });

        var sut = CreateSut<InternalStorageClient>(_s3InternalMock.Object, InternalBucket, encryptionEnabled: false);

        var result = await sut.DeleteInternalFilesAsync(FileName, TestContext.Current.CancellationToken);

        result.Removed.Should().BeEmpty();

        _s3InternalMock.Verify(x => x.DeleteObjectAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Never);
        _s3ExternalMock.Verify(x => x.DeleteObjectAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task DeleteInternalFilesAsync_WhenDeleteFails_ReportsItAsRemaining()
    {
        SetupExternalExists(true);
        SetupListing(Page(ChunkKey(1)));

        _s3InternalMock.Setup(x => x.DeleteObjectAsync(InternalBucket, ExternalKey, It.IsAny<CancellationToken>()))
            .ThrowsAsync(new AmazonS3Exception("denied") { StatusCode = HttpStatusCode.Forbidden });

        var sut = CreateSut<InternalStorageClient>(_s3InternalMock.Object, InternalBucket, encryptionEnabled: false);

        var result = await sut.DeleteInternalFilesAsync(FileName, TestContext.Current.CancellationToken);

        result.Removed.Should().Equal(ChunkKey(1));
    }

    [Fact]
    public async Task DeleteInternalFilesAsync_WhenListingFails_Throws_WithoutDeletingAnything()
    {
        SetupExternalExists(true);
        SetupListing(new ListObjectsV2Response { HttpStatusCode = HttpStatusCode.InternalServerError });

        var sut = CreateSut<InternalStorageClient>(_s3InternalMock.Object, InternalBucket, encryptionEnabled: false);

        var act = () => sut.DeleteInternalFilesAsync(FileName, TestContext.Current.CancellationToken);

        await act.Should().ThrowAsync<InvalidOperationException>();

        _s3InternalMock.Verify(x => x.DeleteObjectAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Never);
        _s3ExternalMock.Verify(x => x.DeleteObjectAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Theory]
    [InlineData("CTSM_UKV_PROD_BULK_123456_1_CT_REGISTERED_MOVEMENTS_2026-02-22-074603.csv")]
    [InlineData($"cads/cts/bulk/{FileName}")]
    [InlineData($"{Stem}/../{FileName}")]
    public async Task DeleteInternalFilesAsync_WithNonE2eFileName_ThrowsFormatException_WithoutCallingS3(string fileName)
    {
        var sut = CreateSut<ExternalStorageClient>(_s3ExternalMock.Object, ExternalBucket, encryptionEnabled: false);

        var act = () => sut.DeleteExternalFilesAsync(fileName, TestContext.Current.CancellationToken);

        await act.Should().ThrowAsync<FormatException>();

        _s3InternalMock.VerifyNoOtherCalls();
        _s3ExternalMock.VerifyNoOtherCalls();
    }

    [Theory]
    [InlineData(FileName, $"cads/cts/bulk/{FileName}", $"import/cts/bulk/{FileName}")]
    [InlineData("CTSM_CADS_ETE_DELTA_00002_001_CT_LOCATIONS_2026-07-28-094638.csv",
        "cads/cts/daily/CTSM_CADS_ETE_DELTA_00002_001_CT_LOCATIONS_2026-07-28-094638.csv",
        "import/cts/daily/CTSM_CADS_ETE_DELTA_00002_001_CT_LOCATIONS_2026-07-28-094638.csv")]
    public void ResolveKeys_UsesTheBridgesLayout(string fileName, string externalKey, string internalSourceKey)
    {
        var keys = TestFileManagementService<InternalStorageClient>.ResolveKeys(fileName);

        keys.ExternalKey.Should().Be(externalKey);
        keys.InternalSourceKey.Should().Be(internalSourceKey);
        keys.PartKey(7).Should().Be(internalSourceKey.FormatSplitFileTargetKey(7));
    }

    private void SetupExternalExists(bool exists)
    {
        var sut = CreateSut<ExternalStorageClient>(_s3ExternalMock.Object, ExternalBucket, encryptionEnabled: false);
        var setup = _s3ExternalMock.Setup(x => x.GetObjectMetadataAsync(ExternalBucket, ExternalKey, It.IsAny<CancellationToken>()));

        if (exists)
        {
            setup.ReturnsAsync(new GetObjectMetadataResponse { HttpStatusCode = HttpStatusCode.OK });
        }
        else
        {
            setup.ThrowsAsync(new AmazonS3Exception("Not Found") { StatusCode = HttpStatusCode.NotFound });
        }
    }

    private TestFileManagementService<TClient> CreateSut<TClient>(
        IAmazonS3 s3,
        string bucket,
        bool encryptionEnabled)
        where TClient : IStorageClient, new()
    {
        var factory = new Mock<IS3ClientFactory>();

        factory.Setup(x => x.GetClientInfo<TClient>())
               .Returns(new S3ClientFactory.ClientInfo(s3, bucket));

        var options = Options.Create(new EncryptionConfig
        {
            CurrentKeyId = TestEncryptionKeyProvider.CurrentKeyId,
            Keys = new Dictionary<string, string> { [TestEncryptionKeyProvider.CurrentKeyId] = TestEncryptionKeyProvider.CurrentKeyBase64 },
            StorageEncryptionEnabled = encryptionEnabled
        });

        return new TestFileManagementService<TClient>(
            factory.Object,
            _encryptor,
            options,
            NullLogger<TestFileManagementService<TClient>>.Instance);
    }

    private void SetupListing(params ListObjectsV2Response[] pages)
    {
        var sequence = _s3InternalMock.SetupSequence(x => x.ListObjectsV2Async(It.IsAny<ListObjectsV2Request>(), It.IsAny<CancellationToken>()));
        foreach (var page in pages)
        {
            sequence = sequence.ReturnsAsync(page);
        }
    }

    private static ListObjectsV2Response Page(params string[] keys) => new()
    {
        HttpStatusCode = HttpStatusCode.OK,
        S3Objects = [.. keys.Select(k => new S3Object { Key = k, Size = 1 })]
    };

    private static string Chunk(int records)
    {
        var builder = new StringBuilder();
        builder.AppendLine("record_type|column_one|column_two");
        for (var i = 1; i <= records; i++)
        {
            builder.AppendLine($"D|{i}|Value {i}");
        }

        return builder.ToString();
    }

    private static byte[] Encode(string content) => Encoding.UTF8.GetBytes(content);

    private async Task<byte[]> EncryptAsync(string content)
    {
        using var input = new MemoryStream(Encode(content));
        using var output = new MemoryStream();
        await _encryptor.EncryptAsync(input, output, cancellationToken: TestContext.Current.CancellationToken);
        return output.ToArray();
    }
}