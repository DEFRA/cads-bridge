namespace CadsBridge.Endpoints.Testing.Models;

public record DeleteFilesResponse
{
    public required string Filename { get; init; }
    public required IList<string> Removed { get; init; }
    public required IList<DeletedFileInfo> AlreadyAbsent { get; init; }

    public record DeletedFileInfo(string Filename, string Location);
}

