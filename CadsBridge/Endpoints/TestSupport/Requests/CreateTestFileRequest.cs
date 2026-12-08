using CadsBridge.Application.DataLoad.Scanning;

namespace CadsBridge.Endpoints.TestSupport.Requests;

public record CreateTestFileRequest(
    string FileName,
    string Content,
    DataSourceType DataSource,
    bool OverwriteExisting = false);