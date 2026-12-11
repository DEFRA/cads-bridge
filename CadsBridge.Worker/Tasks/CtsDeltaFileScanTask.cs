using CadsBridge.Application.DataLoad.Scanning;
using CadsBridge.Application.DataLoad.Services;
using CadsBridge.Infrastructure.DataLoad.Configuration;
using Microsoft.Extensions.Logging;

namespace CadsBridge.Worker.Tasks;

public class CtsDeltaFileScanTask(
    IFileDiscoveryService fileDiscoveryService,
    DataLoadConfiguration config,
    TimeProvider timeProvider,
    ILogger<CtsDeltaFileScanTask> logger
    ) : FileScanTask(DataSourceType.CtsDelta, fileDiscoveryService, logger)
{
    protected override string? GetScanPrefix(string? prefix) =>
        config.DeltaScanByDateFolder
            ? $"{prefix}/{timeProvider.GetUtcNow().UtcDateTime:yyyy-MM-dd}"
            : prefix;
}