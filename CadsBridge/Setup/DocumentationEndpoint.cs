using Asp.Versioning.ApiExplorer;
using System.Net;
using System.Text;

namespace CadsBridge.Setup;

public static class DocumentationEndpoint
{
    public const string Route = "/documentation";

    public static IResult GetIndex(IApiVersionDescriptionProvider provider)
    {
        var html = new StringBuilder()
            .AppendLine("<!DOCTYPE html>")
            .AppendLine("<html lang=\"en\">")
            .AppendLine("<head><meta charset=\"utf-8\"><title>CADS Bridge API documentation</title></head>")
            .AppendLine("<body>")
            .AppendLine("<h1>CADS Bridge API</h1>")
            .AppendLine("<ul>");

        foreach (var version in provider.ApiVersionDescriptions.Select(d => WebUtility.HtmlEncode(d.GroupName)))
        {
            html.AppendLine($"<li>{version}: <a href=\"{Route}/{version}.json\">JSON</a> <a href=\"{Route}/{version}.yaml\">YAML</a></li>");
        }

        html.AppendLine("</ul>")
            .AppendLine("</body>")
            .AppendLine("</html>");

        return Results.Content(html.ToString(), "text/html", Encoding.UTF8);
    }
}