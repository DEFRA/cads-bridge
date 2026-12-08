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
    // Delta files are to be delivered into date folders: <prefix>/<yyyy-MM-dd>/<file>
    protected override IReadOnlyList<string?> GetScanPrefixes(string? prefix)
    {
        var days = config.DeltaScanLookbackDays;
        if (days < 1)
        {
            throw new InvalidOperationException($"DataLoad:DeltaScanLookbackDays must be 1 or more, but is {days}.");
        }

        var today = DateOnly.FromDateTime(timeProvider.GetUtcNow().UtcDateTime);

        return [.. Enumerable.Range(0, days).Select(i => $"{prefix}/{today.AddDays(-i):yyyy-MM-dd}")];
    }
}