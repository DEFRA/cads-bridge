namespace CadsBridge.Endpoints.TestSupport.Responses;

public record GetInternalFilesResponse(
    string FileName,
    IReadOnlyList<InternalFileChunkResponse> Chunks);