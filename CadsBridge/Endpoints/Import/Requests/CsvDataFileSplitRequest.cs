namespace CadsBridge.Endpoints.Import.Requests;

public record CsvDataFileSplitRequest(
    List<CsvDataFileSplitRequestItem> Files
);