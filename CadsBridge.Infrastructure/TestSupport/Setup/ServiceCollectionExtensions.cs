using CadsBridge.Application.TestSupport.Services;
using CadsBridge.Infrastructure.Storage.Clients;
using CadsBridge.Infrastructure.TestSupport.Services;
using Microsoft.Extensions.DependencyInjection;

namespace CadsBridge.Infrastructure.TestSupport.Setup;

public static class ServiceCollectionExtensions
{
    public static void AddTestSupport(this IServiceCollection services)
    {
        services.RegisterS3Services();
    }

    private static void RegisterS3Services(this IServiceCollection services)
    {
        services.AddTransient<ITestFileUploadService<ExternalStorageClient>, TestFileUploadService<ExternalStorageClient>>();

        services.AddTransient<ITestFileManagementService<ExternalStorageClient>, TestFileManagementService<ExternalStorageClient>>();
        services.AddTransient<ITestFileManagementService<InternalStorageClient>, TestFileManagementService<InternalStorageClient>>();
    }
}