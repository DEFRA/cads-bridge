namespace CadsBridge.Application.TestSupport.Models;

public sealed record S3FileChunk(string Key, int ChunkNo, long SizeBytes, long RecordCount);