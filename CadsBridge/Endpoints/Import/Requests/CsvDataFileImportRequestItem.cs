namespace CadsBridge.Endpoints.Import.Requests;

public record CsvDataFileImportRequestItem(
    string sourceKey,
    string? destinationPrefix = null
);