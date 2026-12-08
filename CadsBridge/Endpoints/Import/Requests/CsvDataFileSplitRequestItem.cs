using CadsBridge.Core.DataLoad;

namespace CadsBridge.Endpoints.Import.Requests;

public record CsvDataFileSplitRequestItem(
    string Key,
    SplitType SplitType,
    int? SplitValue
);