using System.Text;

namespace CadsBridge.Setup;

public static class DocumentationEndpoint
{
    public const string Route = "/documentation";
    public const string Version = "v1";

    public static IResult GetIndex()
    {
        var html = new StringBuilder()
            .AppendLine("<!DOCTYPE html>")
            .AppendLine("<html lang=\"en\">")
            .AppendLine("<head><meta charset=\"utf-8\"><title>CADS Bridge API documentation</title></head>")
            .AppendLine("<body>")
            .AppendLine("<h1>CADS Bridge API</h1>")
            .AppendLine("<ul>")
            .AppendLine($"<li>{Version}: <a href=\"{Route}/{Version}.json\">JSON</a> <a href=\"{Route}/{Version}.yaml\">YAML</a></li>")
            .AppendLine("</ul>")
            .AppendLine("</body>")
            .AppendLine("</html>");

        return Results.Content(html.ToString(), "text/html", Encoding.UTF8);
    }
}