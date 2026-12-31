using CadsBridge.Application.Attributes;

namespace CadsBridge.Endpoints.Extensions;

public static class InternalApiExtensions
{
    public static TBuilder MarkInternal<TBuilder>(this TBuilder builder)
        where TBuilder : IEndpointConventionBuilder =>
        builder.WithMetadata(new InternalApiAttribute());
}