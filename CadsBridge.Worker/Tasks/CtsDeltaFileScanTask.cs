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
    protected override IReadOnlyList<string?> GetScanPrefixes(string? prefix)
    {
        if (!config.DeltaScanByDateFolder)
        {
            return [prefix];
        }

        var lookbackDays = config.DeltaScanLookbackDays;
        if (lookbackDays < 1)
        {
            throw new InvalidOperationException($"DataLoad:DeltaScanLookbackDays must be 1 or more, but is {lookbackDays}.");
        }

        var today = DateOnly.FromDateTime(timeProvider.GetUtcNow().UtcDateTime);

        var prefixes = new List<string?>();
        for (var i = 0; i < lookbackDays; i++)
        {
            var date = today.AddDays(-i);
            prefixes.Add($"{prefix}/{date:yyyy-MM-dd}");
        }

        return prefixes;
    }
}