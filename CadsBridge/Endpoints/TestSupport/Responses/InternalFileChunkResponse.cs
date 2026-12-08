namespace CadsBridge.Endpoints.TestSupport.Responses;

public record InternalFileChunkResponse(
    string Key,
    int ChunkNo,
    long SizeBytes,
    long RecordCount);