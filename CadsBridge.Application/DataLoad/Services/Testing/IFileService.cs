namespace CadsBridge.Application.DataLoad.Services.Testing;

public interface IFileService
{
    Task<IReadOnlyList<InternalFileChunk>> ListChunksAsync(string fileName, CancellationToken cancellationToken = default);
    Task<DeleteFilesResult> DeleteFilesAsync(string fileName, CancellationToken cancellationToken = default);
}