using CadsBridge.Application.Storage.Abstractions;
using CadsBridge.Application.TestSupport.Models;

namespace CadsBridge.Application.TestSupport.Services;

public interface ITestFileManagementService<TClient> where TClient : IStorageClient, new()
{
    Task<IReadOnlyList<S3FileChunk>> ListInternalPartsAsync(string fileName, CancellationToken cancellationToken = default);
    Task<DeleteS3FileResult> DeleteExternalFilesAsync(string fileName, CancellationToken cancellationToken = default);
    Task<DeleteS3FileResult> DeleteInternalFilesAsync(string fileName, CancellationToken cancellationToken = default);
}