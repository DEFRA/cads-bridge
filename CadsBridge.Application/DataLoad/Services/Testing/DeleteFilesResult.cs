namespace CadsBridge.Application.DataLoad.Services.Testing;

public record DeleteFilesResult(IList<string> Removed, IList<string> NotPresent);