using Amazon.S3;
using Amazon.S3.Model;
using CadsBridge.Application.DataLoad.Scanning;
using CadsBridge.Application.Encryption;
using CadsBridge.Application.Extensions;
using CadsBridge.Application.Storage.Abstractions;
using CadsBridge.Application.TestSupport.Models;
using CadsBridge.Application.TestSupport.Services;
using CadsBridge.Core.Attributes;
using CadsBridge.Infrastructure.DataLoad.Csv.Extensions;
using CadsBridge.Infrastructure.DataLoad.Sources.Parsers;
using CadsBridge.Infrastructure.Encryption.Configuration;
using CadsBridge.Infrastructure.Storage.Abstractions;
using CadsBridge.Infrastructure.Storage.Factories;
using CadsBridge.Infrastructure.TestSupport.Constants;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using System.Globalization;
using System.IO.Pipelines;
using System.Net;
using System.Text;
using System.Text.RegularExpressions;

namespace CadsBridge.Infrastructure.TestSupport.Services;

public partial class TestFileManagementService<TClient>(
    IS3ClientFactory s3ClientFactory,
    IFileEncryptor fileEncryptor,
    IOptions<EncryptionConfig> encryptionOptions,
    ILogger<TestFileManagementService<TClient>> logger)
    : ITestFileManagementService<TClient> where TClient : IStorageClient, new()
{
    private readonly S3ClientFactory.ClientInfo _clientInfo = s3ClientFactory.GetClientInfo<TClient>();

    [GeneratedRegex(@"-part-(?<chunkNumber>\d{1,9})\.csv$", RegexOptions.CultureInvariant, 1000)]
    private static partial Regex ChunkNumberPattern();

    public async Task<IReadOnlyList<S3FileChunk>> ListInternalPartsAsync(string fileName, CancellationToken cancellationToken = default)
    {
        var keys = ResolveKeys(fileName);
        var parts = await ListPartsAsync(keys, cancellationToken);

        var chunks = new List<S3FileChunk>(parts.Count);
        foreach (var (chunkNo, s3Object) in parts.OrderBy(p => p.ChunkNo))
        {
            var recordCount = await CountDataRecordsAsync(s3Object.Key, cancellationToken);
            chunks.Add(new S3FileChunk(s3Object.Key, chunkNo, s3Object.Size ?? 0, recordCount));
        }

        if (logger.IsEnabled(LogLevel.Information))
        {
            logger.LogInformation(
                "Listed {ChunkCount} internal chunks for test file {FileName} ({RecordCount} records)",
                chunks.Count, fileName, chunks.Sum(c => c.RecordCount));
        }

        return chunks;
    }

    public async Task<DeleteS3FileResult> DeleteExternalFilesAsync(string fileName, CancellationToken cancellationToken = default)
    {
        var removedFiles = new List<string>();

        var keys = ResolveKeys(fileName);

        if (await ObjectExistsAsync(keys.ExternalKey, cancellationToken))
        {
            var (externalFile, externalFileDeleted) = await DeleteObjectAsync(keys.ExternalKey, cancellationToken);

            if (externalFileDeleted)
                removedFiles.Add(externalFile!);
        }

        return new DeleteS3FileResult(fileName, removedFiles);
    }

    public async Task<DeleteS3FileResult> DeleteInternalFilesAsync(string fileName, CancellationToken cancellationToken = default)
    {
        var removedFiles = new List<string>();

        var keys = ResolveKeys(fileName);
        var parts = await ListPartsAsync(keys, cancellationToken);

        var deleteTasks = await Task.WhenAll(
            parts
                .OrderBy(x => x.ChunkNo)
                .Select(x => DeleteObjectAsync(x.Object.Key, cancellationToken)));

        var removedInternalFiles = deleteTasks.Where(x => x.Removed).Select(x => x.Filename).ToList();

        removedFiles.AddRange(removedInternalFiles!);

        return new DeleteS3FileResult(fileName, removedFiles);
    }

    internal static string GetPartsFolder(string fileName) => ResolveKeys(fileName).PartsFolder;

    internal static FileKeys ResolveKeys(string fileName)
    {
        if (!CtsmFilenameParser.TryParse(fileName, out var parsed) || parsed is null || !TestSupportConstants.ValidE2EFilenamePattern().IsMatch(fileName))
        {
            throw new FormatException($"fileName '{fileName}' is not valid.");
        }

        var info = MapDataSourceInfo(fileName, parsed);
        var internalSourceKey = $"{info.DestinationPrefix}/{fileName}";
        var firstPartKey = internalSourceKey.FormatSplitFileTargetKey();

        var keys = new FileKeys(
            ExternalKey: $"{info.Prefix}/{fileName}",
            InternalSourceKey: internalSourceKey,
            PartsFolder: firstPartKey[..(firstPartKey.LastIndexOf('/') + 1)]);

        return keys;
    }

    internal sealed record FileKeys(string ExternalKey, string InternalSourceKey, string PartsFolder)
    {
        public string PartKey(int chunkNo) => InternalSourceKey.FormatSplitFileTargetKey(chunkNo);
    }

    private async Task<(string? Filename, bool Removed)> DeleteObjectAsync(
        string key,
        CancellationToken cancellationToken)
    {
        try
        {
            await _clientInfo.Client.DeleteObjectAsync(_clientInfo.BucketName, key, cancellationToken);
            return (key, true);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger.LogError(ex, "Failed to delete test object {Key} from {BucketName}", key, _clientInfo.BucketName);
            return (null, false);
        }
    }

    private async Task<bool> ObjectExistsAsync(
        string key,
        CancellationToken cancellationToken)
    {
        try
        {
            var response = await _clientInfo.Client.GetObjectMetadataAsync(_clientInfo.BucketName, key, cancellationToken);
            return response.HttpStatusCode == HttpStatusCode.OK;
        }
        catch (AmazonS3Exception ex) when (ex.StatusCode == HttpStatusCode.NotFound)
        {
            return false;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger.LogError(ex, "Failed to check whether test object {Key} exists in {BucketName}", key, _clientInfo.BucketName);
            return false;
        }
    }

    private static DataSourceTypeInfoAttribute MapDataSourceInfo(string fileName, CtsmFilename parsed)
    {
        var info = Enum.GetValues<DataSourceType>()
                       .Select(t => t.GetAttribute<DataSourceTypeInfoAttribute>())
                       .FirstOrDefault(attr => attr != null && string.Equals(attr.Name, parsed.Type, StringComparison.OrdinalIgnoreCase))
                   ?? throw new FormatException($"fileName '{fileName}' does not have a mapped data source type.");

        return info;
    }

    private async Task<List<(int ChunkNo, S3Object Object)>> ListPartsAsync(
        FileKeys keys,
        CancellationToken cancellationToken)
    {
        var folder = keys.PartsFolder;
        var result = new List<(int, S3Object)>();
        var request = new ListObjectsV2Request { BucketName = _clientInfo.BucketName, Prefix = folder, Delimiter = "/" };

        ListObjectsV2Response response;

        do
        {
            response = await _clientInfo.Client.ListObjectsV2Async(request, cancellationToken);

            if (response.HttpStatusCode != HttpStatusCode.OK)
            {
                throw new InvalidOperationException($"Failed to list '{folder}'. StatusCode: {response.HttpStatusCode}");
            }

            foreach (var s3Object in response.S3Objects ?? [])
            {
                if (TryGetChunkNumber(s3Object.Key, out var chunkNumber) && string.Equals(s3Object.Key, keys.PartKey(chunkNumber), StringComparison.Ordinal))
                {
                    result.Add((chunkNumber, s3Object));
                }
            }

            request.ContinuationToken = response.NextContinuationToken;
        } while (response.IsTruncated.GetValueOrDefault());

        return result;
    }

    private static bool TryGetChunkNumber(string key, out int chunkNumber)
    {
        chunkNumber = 0;

        var match = ChunkNumberPattern().Match(key);
        if (!match.Success)
        {
            return false;
        }

        chunkNumber = int.Parse(match.Groups["chunkNumber"].Value, CultureInfo.InvariantCulture);
        return true;
    }

    private async Task<long> CountDataRecordsAsync(
        string key,
        CancellationToken cancellationToken)
    {
        using var response = await _clientInfo.Client.GetObjectAsync(_clientInfo.BucketName, key, cancellationToken);

        if (!encryptionOptions.Value.StorageEncryptionEnabled)
        {
            return await CountDataRecordsAsync(response.ResponseStream, cancellationToken);
        }

        var pipe = new Pipe();
        var decryptTask = DecryptIntoPipeAsync(response.ResponseStream, pipe.Writer, cancellationToken);
        var countTask = CountFromPipeAsync(pipe.Reader, cancellationToken);

        await Task.WhenAll(decryptTask, countTask);
        return await countTask;
    }

    private async Task DecryptIntoPipeAsync(Stream encrypted, PipeWriter writer, CancellationToken cancellationToken)
    {
        try
        {
            await using var output = writer.AsStream(leaveOpen: true);
            await fileEncryptor.DecryptAsync(encrypted, output, cancellationToken: cancellationToken);
            await writer.CompleteAsync();
        }
        catch (Exception ex)
        {
            await writer.CompleteAsync(ex);
            throw;
        }
    }

    private static async Task<long> CountFromPipeAsync(PipeReader reader, CancellationToken cancellationToken)
    {
        try
        {
            await using var plaintext = reader.AsStream(leaveOpen: true);
            return await CountDataRecordsAsync(plaintext, cancellationToken);
        }
        finally
        {
            await reader.CompleteAsync();
        }
    }

    internal static async Task<long> CountDataRecordsAsync(Stream plaintext, CancellationToken cancellationToken)
    {
        using var reader = new StreamReader(plaintext, Encoding.UTF8, detectEncodingFromByteOrderMarks: true, leaveOpen: true);

        long count = 0;
        while (await reader.ReadLineAsync(cancellationToken) is { } line)
        {
            if (line.StartsWith(TestSupportConstants.DataRecordPrefix, StringComparison.Ordinal))
            {
                count++;
            }
        }

        return count;
    }
}