namespace CadsBridge.Application.TestSupport.Models;

public record DeleteS3FileResult(string FileName, IReadOnlyList<string> Removed);