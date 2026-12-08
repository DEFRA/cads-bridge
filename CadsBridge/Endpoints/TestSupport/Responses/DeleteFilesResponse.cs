namespace CadsBridge.Endpoints.TestSupport.Responses;

public record DeleteFilesResponse(
    string FileName,
    IReadOnlyList<string> Removed);