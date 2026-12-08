using Amazon.S3.Model;
using CadsBridge.Application.DataLoad.Scanning;
using CadsBridge.Application.Extensions;
using CadsBridge.Application.Storage.Abstractions;
using CadsBridge.Application.TestSupport.Models;
using CadsBridge.Application.TestSupport.Services;
using CadsBridge.Core.Attributes;
using CadsBridge.Core.Exceptions;
using CadsBridge.Infrastructure.Crypto;
using CadsBridge.Infrastructure.DataLoad.Configuration;
using CadsBridge.Infrastructure.DataLoad.Sources;
using CadsBridge.Infrastructure.Storage.Abstractions;
using CadsBridge.Infrastructure.Storage.Factories;
using Microsoft.Extensions.Logging;

namespace CadsBridge.Infrastructure.TestSupport.Services;

public class TestFileUploadService<TClient>(
    IS3ClientFactory s3ClientFactory,
    IAesCryptoTransform aesCryptoTransform,
    DataLoadConfiguration config,
    ILogger<TestFileUploadService<TClient>> logger)
    : ITestFileUploadService<TClient> where TClient : IStorageClient, new()
{
    private readonly S3ClientFactory.ClientInfo _clientInfo = s3ClientFactory.GetClientInfo<TClient>();

    public async Task<S3UploadDetails> UploadAsync(string key, string data, DataSourceType dataSource, bool overwriteExisting, CancellationToken cancellationToken = default)
    {
        if (!overwriteExisting && await CheckIfFileExists(key, dataSource, cancellationToken))
        {
            throw new ConflictException($"File with key '{key}' already exists and overwriteExisting is set to false.");
        }

        var encryptedStream = await GetEncryptedStream(data, key, dataSource, cancellationToken);

        var uploadDetails = await UploadStreamToS3(encryptedStream, key, dataSource, cancellationToken);

        return uploadDetails;
    }

    private async Task<bool> CheckIfFileExists(string key, DataSourceType dataSource, CancellationToken cancellationToken)
    {
        try
        {
            var prefix = dataSource.GetAttribute<DataSourceTypeInfoAttribute>()!.Prefix;
            var metadata = await _clientInfo.Client.GetObjectMetadataAsync(_clientInfo.BucketName, $"{prefix}/{key}", cancellationToken);
            return metadata != null;
        }
        catch (Amazon.S3.AmazonS3Exception ex) when (ex.StatusCode == System.Net.HttpStatusCode.NotFound)
        {
            return false;
        }
    }

    private async Task<Stream> GetEncryptedStream(string data, string key, DataSourceType dataSource, CancellationToken cancellationToken)
    {
        try
        {
            var salt = config.Salt;
            var password = DataSourceStrategyFactory.Create(dataSource).DeriveDecryptionPassword(key);

            using var inputStream = new MemoryStream(System.Text.Encoding.UTF8.GetBytes(data));
            var encryptedStream = new MemoryStream();
            encryptedStream.Position = 0;
            await aesCryptoTransform.EncryptStreamAsync(inputStream, encryptedStream, password, salt, cancellationToken: cancellationToken);
            return encryptedStream;
        }
        catch (FormatException)
        {
            if (logger.IsEnabled(LogLevel.Error))
            {
                logger.LogError("Error encrypting data for key '{Key}' and data source '{DataSource}'", key, dataSource);
            }
            throw;
        }
        catch (Exception e)
        {
            if (logger.IsEnabled(LogLevel.Error))
            {
                logger.LogError(e, "Error encrypting data for key '{Key}' and data source '{DataSource}'", key, dataSource);
            }
            throw;
        }
    }

    private async Task<S3UploadDetails> UploadStreamToS3(Stream stream, string fileName, DataSourceType dataSource, CancellationToken cancellationToken)
    {
        try
        {
            var streamLength = stream.Length;
            var prefix = dataSource.GetAttribute<DataSourceTypeInfoAttribute>()!.Prefix;
            var key = $"{prefix}/{fileName}";
            var request = new PutObjectRequest
            {
                BucketName = _clientInfo.BucketName,
                Key = key,
                InputStream = stream,
                ContentType = "application/octet-stream" // Adjust MIME type as needed
            };

            await _clientInfo.Client.PutObjectAsync(request, cancellationToken);
            return new S3UploadDetails(key, streamLength, _clientInfo.BucketName, DateTimeOffset.UtcNow);
        }
        catch (Exception e)
        {
            if (logger.IsEnabled(LogLevel.Error))
            {
                logger.LogError(e, "Error uploading stream to S3 for file '{FileName}'", fileName);
            }
            throw;
        }
    }
}