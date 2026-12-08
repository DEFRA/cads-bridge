using CadsBridge.Application.DataLoad.Scanning;
using CadsBridge.Application.Storage.Abstractions;
using CadsBridge.Application.TestSupport.Models;

namespace CadsBridge.Application.TestSupport.Services;

public interface ITestFileUploadService<TClient> where TClient : IStorageClient, new()
{
    Task<S3UploadDetails> UploadAsync(
        string key,
        string data,
        DataSourceType dataSource,
        bool overwriteExisting,
        CancellationToken cancellationToken = default);
}