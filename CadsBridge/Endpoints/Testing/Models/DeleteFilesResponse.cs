namespace CadsBridge.Endpoints.Testing.Models;

public record DeleteFilesResponse(
    string FileName,
    IReadOnlyList<string> Removed);
