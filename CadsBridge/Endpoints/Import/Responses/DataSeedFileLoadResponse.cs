namespace CadsBridge.Endpoints.Import.Responses;

public record DataSeedFileLoadResponse(int FileCount, List<string> Files);