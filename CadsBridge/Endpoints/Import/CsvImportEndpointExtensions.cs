using Asp.Versioning;
using CadsBridge.Application.DataLoad.Jobs;
using CadsBridge.Application.DataLoad.Scanning;
using CadsBridge.Application.DataLoad.Services;
using CadsBridge.Core.Correlation;
using CadsBridge.Endpoints.Import.Requests;
using CadsBridge.Infrastructure.Authentication.Configuration;
using Microsoft.AspNetCore.Mvc;
using System.Threading.Channels;

namespace CadsBridge.Endpoints.Import;

public static class CsvImportEndpointExtensions
{
    public static void CreateCsvImportEndpoints(this IEndpointRouteBuilder app)
    {
        var versionSet = app
            .NewApiVersionSet()
            .HasApiVersion(new ApiVersion(1, 0))
            .ReportApiVersions()
            .Build();

        var v1 = app
            .MapGroup("/api/v{version:apiVersion}")
            .WithApiVersionSet(versionSet)
            .MapToApiVersion(new ApiVersion(1, 0));

        v1.MapPost("import", Import)
            .RequireAuthorization(AuthenticationConstants.DefaultPolicy);

        v1.MapPost("split", Split)
            .RequireAuthorization(AuthenticationConstants.DefaultPolicy);

        v1.MapGet("data-seed/import", GetDataSeed)
            .RequireAuthorization(AuthenticationConstants.DefaultPolicy);
    }

    private static async Task<IResult> GetDataSeed(Channel<DataSeedFileLoadJob> channel, IConfiguration configuration, IDataSeedFileLoadService dataSeedFileLoader)
    {
        if (!configuration.GetValue<bool>("EnableDataSeedingImportEndpoints", false))
        {
            return Results.Ok("Data seeding import is disabled.");
        }

        var files = dataSeedFileLoader.GetFiles();
        if (files.Count == 0)
        {
            return Results.Ok("No data seed files found.");
        }

        foreach (var file in files)
        {
            var jobId = Guid.NewGuid().ToString("N");
            await channel.Writer.WriteAsync(new DataSeedFileLoadJob(
                JobId: jobId,
                FileName: file.FilePath,
                TargetKey: $"data-seed/{file.FileName}",
                CorrelationId: CorrelationIdContext.Value
            ));
        }

        return Results.Ok(new { fileCount = files.Count, files = files.Select(f => f.FileName) });
    }

    private static async Task<IResult> Import(
        [FromBody] CsvDataFileImportRequest request,
        Channel<CsvDataFileImportJob> channel,
        ILogger<Program> logger,
        CancellationToken cancellationToken)
    {
        var jobs = new List<CsvDataFileImportJob>(request.Files.Count);
        foreach (var importFile in request.Files)
        {
            var destinationPrefix = importFile.destinationPrefix;
            if (string.IsNullOrWhiteSpace(destinationPrefix) &&
                !DataSourceTypeExtensions.TryResolveDestinationPrefix(importFile.sourceKey, out destinationPrefix))
            {
                return Results.BadRequest(
                    $"No destinationPrefix supplied for '{importFile.sourceKey}' and none could be resolved from the configured data source type source prefixes.");
            }

            jobs.Add(new CsvDataFileImportJob(
                SourceKey: importFile.sourceKey,
                DestinationPrefix: destinationPrefix!,
                CorrelationId: CorrelationIdContext.Value));
        }

        var sourceKeys = jobs.Select(job => job.SourceKey).ToList();
        foreach (var job in jobs)
        {
            var sourceKey = job.SourceKey;
            try
            {
                await channel.Writer.WriteAsync(job, cancellationToken);
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Failed to initiate import for {SourceKey}",
                    sourceKey);
            }
        }

        return Results.Ok(new { SourceKeysImporting = sourceKeys });
    }

    private static async Task<IResult> Split([FromBody] CsvDataFileSplitRequest request, Channel<CsvDataFileSplitJob> channel)
    {
        foreach (var file in request.Files)
        {
            await channel.Writer.WriteAsync(new CsvDataFileSplitJob(file.Key, CorrelationId: CorrelationIdContext.Value));
        }

        return Results.Ok();
    }
}