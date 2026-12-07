namespace CadsBridge.Application.DataLoad.Services.Testing;

public record DeleteFilesResult(string FileName, IReadOnlyList<string> Removed);
