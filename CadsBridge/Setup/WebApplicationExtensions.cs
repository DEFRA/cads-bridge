using CadsBridge.Core.Correlation;
using CadsBridge.Endpoints.Import;
using CadsBridge.Endpoints.SqsAdmin;
using CadsBridge.Endpoints.TestSupport;
using CadsBridge.Infrastructure.Authentication.Configuration;
using CadsBridge.Middleware;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using System.Diagnostics.CodeAnalysis;

namespace CadsBridge.Setup;

public static class WebApplicationExtensions
{
    [ExcludeFromCodeCoverage]
    public static void ConfigureRequestPipeline(this WebApplication app)
    {
        var env = app.Services.GetRequiredService<IWebHostEnvironment>();
        var applicationLifetime = app.Services.GetRequiredService<IHostApplicationLifetime>();
        var logger = app.Services.GetRequiredService<ILogger<Program>>();
        var configuration = app.Services.GetRequiredService<IConfiguration>();
        var healthcheckMaskingEnabled = configuration.GetValue<bool>("HealthcheckMaskingEnabled");

        if (logger.IsEnabled(LogLevel.Information))
        {
            applicationLifetime.ApplicationStarted.Register(() =>
                logger.LogInformation("{ApplicationName} started", env.ApplicationName));
            applicationLifetime.ApplicationStopping.Register(() =>
                logger.LogInformation("{ApplicationName} stopping", env.ApplicationName));
            applicationLifetime.ApplicationStopped.Register(() =>
                logger.LogInformation("{ApplicationName} stopped", env.ApplicationName));
        }

        app.UseHeaderPropagation();
        app.UseRouting();

        app.UseMiddleware<ExceptionHandlingMiddleware>();
        app.UseCorrelationId();

        // Supporting API documentation for the CDP API Gateway /documentation
        // The bare path shows links to the available versions and the versioned paths serve each OpenAPI document.
        _ = app.MapGet(DocumentationEndpoint.Route, DocumentationEndpoint.GetIndex)
            .AllowAnonymous();

        foreach (var format in new[] { "json", "yaml" })
        {
            _ = app.MapOpenApi($"{DocumentationEndpoint.Route}/{{documentName}}.{format}")
                .WithDocumentPerVersion()
                .AllowAnonymous();
        }

        app.UseAuthentication();
        app.UseAuthorization();

        app.MapControllers();

        app.MapGet("/", () => "OK").AllowAnonymous();

        // Liveness only: used by the platform container health check.
        app.MapHealthChecks("/health", new HealthCheckOptions
        {
            Predicate = _ => false
        }).AllowAnonymous();

        // Diagnostics: runs every registered check. Requires an API key.
        app.MapHealthChecks("/health/details", new HealthCheckOptions()
        {
            Predicate = _ => true,
            ResponseWriter = (context, healthReport) =>
            {
                context.Response.ContentType = "application/json; charset=utf-8";
                return context.Response.WriteAsync(HealthCheckWriter.WriteHealthStatusAsJson(
                    healthReport,
                    healthcheckMaskingEnabled: healthcheckMaskingEnabled,
                    excludeHealthy: false,
                    indented: true));
            },
            ResultStatusCodes =
            {
                [HealthStatus.Healthy] = StatusCodes.Status200OK,
                [HealthStatus.Degraded] = StatusCodes.Status200OK,
                [HealthStatus.Unhealthy] = StatusCodes.Status503ServiceUnavailable
            }
        }).RequireAuthorization(AuthenticationConstants.DefaultPolicy);

        app.CreateCsvImportEndpoints();

        if (configuration.GetValue("EnableTestSupportEndpoints", false))
        {
            app.CreateTestSupportEndpoints();
        }

        if (configuration.GetValue("EnableAdminEndpoints", false))
        {
            app.CreateSqsAdminEndpoints();
        }
    }
}