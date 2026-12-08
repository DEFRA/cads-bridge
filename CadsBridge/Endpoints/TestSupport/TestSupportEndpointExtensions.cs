using CadsBridge.Application.TestSupport.Services;
using CadsBridge.Core.Exceptions;
using CadsBridge.Endpoints.TestSupport.Requests;
using CadsBridge.Endpoints.TestSupport.Responses;
using CadsBridge.Endpoints.TestSupport.Validators;
using CadsBridge.Infrastructure.Authentication.Configuration;
using CadsBridge.Infrastructure.Storage.Clients;
using FluentValidation;
using Microsoft.AspNetCore.Mvc;
using System.Text;

namespace CadsBridge.Endpoints.TestSupport;

public static class TestSupportEndpointExtensions
{
    private const int MaxContentSizeBytes = 64 * 1024;

    public static void CreateTestSupportEndpoints(this IEndpointRouteBuilder app)
    {
        app.MapPost("/api/v1/test-support/files", UploadTestFilesToExternalS3)
            .RequireAuthorization(AuthenticationConstants.DefaultPolicy);

        app.MapGet("/api/v1/test-support/internal-files", GetInternalFiles)
            .RequireAuthorization(AuthenticationConstants.DefaultPolicy);

        app.MapDelete("/api/v1/test-support/files", DeleteFiles)
            .RequireAuthorization(AuthenticationConstants.DefaultPolicy);
    }

    private static async Task<IResult> UploadTestFilesToExternalS3(
        [FromBody] CreateTestFileRequest request,
        IValidator<CreateTestFileRequest> validator,
        ITestFileUploadService<ExternalStorageClient> externalFileUploadService,
        CancellationToken cancellationToken)
    {
        await validator.ValidateAndThrowAsync(request, cancellationToken);

        if (Encoding.UTF8.GetByteCount(request.Content) > MaxContentSizeBytes)
        {
            throw new PayloadTooLargeException(
                $"Content exceeds the maximum allowed size of {MaxContentSizeBytes} bytes for test file uploads.");
        }

        var uploadDetails = await externalFileUploadService.UploadAsync(request.FileName, request.Content, request.DataSource, request.OverwriteExisting, cancellationToken);

        var result = new CreateTestFileResponse(request.FileName, uploadDetails.BucketName, uploadDetails.Key, uploadDetails.Size, uploadDetails.UploadTime);
        return Results.Created(uploadDetails.Key, result);
    }

    private static async Task<IResult> GetInternalFiles(
        [FromQuery] string? fileName,
        ITestFileManagementService<InternalStorageClient> internalFileManagementService,
        GetInternalFilesRequestValidator validator,
        CancellationToken cancellationToken)
    {
        var request = new GetInternalFilesRequest(fileName);
        var validationResult = await validator.ValidateAsync(request, cancellationToken);

        if (!validationResult.IsValid)
        {
            var validationErrors = validationResult.ToDictionary();
            return Results.ValidationProblem(validationErrors);
        }

        var chunks = await internalFileManagementService.ListInternalPartsAsync(fileName ?? string.Empty, cancellationToken);

        var response = new GetInternalFilesResponse(
            fileName!,
            [.. chunks.Select(c => new InternalFileChunkResponse(c.Key, c.ChunkNo, c.SizeBytes, c.RecordCount))]);

        return Results.Ok(response);
    }

    private static async Task<IResult> DeleteFiles(
        [FromQuery] string? fileName,
        IValidator<DeleteFilesRequest> validator,
        ITestFileManagementService<ExternalStorageClient> externalFileManagementService,
        ITestFileManagementService<InternalStorageClient> internalFileManagementService,
        CancellationToken cancellationToken)
    {
        var request = new DeleteFilesRequest(fileName);
        var validationResult = await validator.ValidateAsync(request, cancellationToken);

        if (!validationResult.IsValid)
        {
            var validationErrors = validationResult.ToDictionary();
            return Results.ValidationProblem(validationErrors);
        }

        var externalTask = externalFileManagementService.DeleteExternalFilesAsync(fileName!, cancellationToken);
        var internalTask = internalFileManagementService.DeleteInternalFilesAsync(fileName!, cancellationToken);

        var results = await Task.WhenAll(externalTask, internalTask);

        string[] removedItems = [.. results[0].Removed, .. results[1].Removed];

        return Results.Ok(new DeleteFilesResponse(fileName!, removedItems));
    }
}