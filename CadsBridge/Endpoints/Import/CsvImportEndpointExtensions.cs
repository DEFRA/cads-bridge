using CadsBridge.Application.DataLoad.Jobs;
using CadsBridge.Application.DataLoad.Scanning;
using CadsBridge.Application.DataLoad.Services;
using CadsBridge.Core.Correlation;
using CadsBridge.Endpoints.Extensions;
using CadsBridge.Endpoints.Import.Requests;
using CadsBridge.Endpoints.Import.Responses;
using CadsBridge.Endpoints.Versioning;
using CadsBridge.Infrastructure.Authentication.Configuration;
using Microsoft.AspNetCore.Mvc;
using System.Threading.Channels;

namespace CadsBridge.Endpoints.Import;

public static class CsvImportEndpointExtensions
{
    public const string ApiRoutePrefix = "cads/storage";

    public static void CreateCsvImportEndpoints(this IEndpointRouteBuilder app)
    {
        var storageApp = app.MapVersionedApi(ApiRoutePrefix)
            .MarkInternal();

        var fileImport = storageApp.MapGroup(string.Empty)
            .RequireAuthorization(AuthenticationConstants.DefaultPolicy)
            .WithTags("FileImport")
            .ProducesProblem(StatusCodes.Status401Unauthorized)
            .ProducesProblem(StatusCodes.Status403Forbidden)
            .ProducesProblem(StatusCodes.Status500InternalServerError);

        fileImport.MapPost("/import", Import)
            .Produces<CsvDataFileImportResponse>(StatusCodes.Status200OK)
            .ProducesProblem(StatusCodes.Status400BadRequest);

        fileImport.MapPost("/split", Split)
            .Produces<CsvDataFileSplitResponse>(StatusCodes.Status200OK);

        fileImport.MapGet("/data-seed/import", GetDataSeed)
            .Produces<DataSeedFileLoadResponse>(StatusCodes.Status200OK);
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

        return Results.Ok(new CsvDataFileImportResponse(sourceKeys));
    }

    private static async Task<IResult> Split([FromBody] CsvDataFileSplitRequest request, Channel<CsvDataFileSplitJob> channel)
    {
        foreach (var file in request.Files)
        {
            await channel.Writer.WriteAsync(new CsvDataFileSplitJob(file.Key, CorrelationId: CorrelationIdContext.Value));
        }

        return Results.Ok(new CsvDataFileSplitResponse(CorrelationIdContext.Value ?? Guid.NewGuid().ToString()));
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

        return Results.Ok(new DataSeedFileLoadResponse(files.Count, [.. files.Select(f => f.FileName)]));
    }
}