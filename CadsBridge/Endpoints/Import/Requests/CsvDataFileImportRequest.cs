namespace CadsBridge.Endpoints.Import.Requests;

public record CsvDataFileImportRequest(
    List<CsvDataFileImportRequestItem> Files
);