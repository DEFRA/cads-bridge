using CadsBridge.Core.FileSystem;
using CadsBridge.Infrastructure.ApiClients.Setup;
using CadsBridge.Infrastructure.Authentication.Setup;
using CadsBridge.Infrastructure.Crypto;
using CadsBridge.Infrastructure.DataLoad.Setup;
using CadsBridge.Infrastructure.Encryption.Setup;
using CadsBridge.Infrastructure.FileSystem;
using CadsBridge.Infrastructure.Messaging.Setup;
using CadsBridge.Infrastructure.Storage.Setup;
using CadsBridge.Infrastructure.TestSupport.Setup;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace CadsBridge.Infrastructure.Setup;

public static class ServiceCollectionExtensions
{
    public static IServiceCollection AddInfrastructureLayer(this IServiceCollection services, IConfiguration config)
    {
        services.AddTestSupport();

        services.AddStorage(config);

        services.AddAmazonS3Core(config);

        services.AddApiClients(config);

        services.AddDataLoad(config);

        services.RegistryCrypto();

        services.RegistryFileSystem();

        services.AddMessagingDependencies(config);

        services.AddSqsAdmin(config);

        services.AddAwsSts(config);

        services.AddEncryption(config);

        return services;
    }

    public static void RegistryCrypto(this IServiceCollection services)
    {
        services.AddTransient<IAesCryptoTransform, AesCryptoTransform>();
    }

    public static void RegistryFileSystem(this IServiceCollection services)
    {
        services.AddTransient<IFileSystemWrapper, FileSystemWrapper>();
    }
}