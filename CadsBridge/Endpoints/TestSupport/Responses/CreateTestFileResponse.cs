namespace CadsBridge.Endpoints.TestSupport.Responses;

public record CreateTestFileResponse(
    string FileName,
    string ExternalS3Bucket,
    string ExternalS3Key,
    long SizeBytes,
    DateTimeOffset UploadedAt);