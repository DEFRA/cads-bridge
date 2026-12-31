using System.Text.RegularExpressions;
using System.Xml.Linq;

namespace CadsBridge.Tests.Unit.Architecture;

/// <summary>
/// Structural rules for CADS Bridge, read from project files and source text.
/// Each rule returns one stable key per violation. See architecture-review/SKILL.md.
/// <para>
/// A key identifies a breach so it can be listed in <see cref="KnownExceptions"/>. The format is
/// "Project:Type" or "Project/path/File.cs" depending on the rule, and is stated on each constant.
/// Only the production projects in the repository root are scanned (not the tests folder).
/// </para>
/// </summary>
public static partial class ArchitectureRules
{
    /// <summary>
    /// Checks: a project may only reference the projects its layer allows.
    /// Core references nothing. Application references Core. Infrastructure references Core and Application.
    /// Worker references Core, Application and Infrastructure. The web project (CadsBridge) may reference all of them.
    /// A project in the root with no layer (a new project) is also reported, so that it gets a layer and a rule.
    /// Key: "Project -> Reference".
    /// Fix: remove the reference. Declare an interface in Core or Application and implement it in Infrastructure.
    /// </summary>
    public const string ProjectReferences = "project-references";

    /// <summary>
    /// Checks: no using directive in Core or Application for an outer layer or an I/O or hosting SDK.
    /// Core must not use Application, Infrastructure, Worker or web project namespaces, or Amazon, ASP.NET Core,
    /// Microsoft.Extensions.Hosting, Serilog or Quartz.
    /// Application must not use Infrastructure, Worker or web project namespaces, or Amazon, ASP.NET Core
    /// (WebUtilities excepted), Serilog or Quartz.
    /// Use Microsoft.Extensions.Logging in Core and Application; Serilog belongs in Infrastructure or the web project.
    /// Key: "Project/path/File.cs".
    /// Fix: declare an interface or small model in Core or Application, and put the code that touches the SDK in Infrastructure.
    /// </summary>
    public const string InnerLayerUsings = "inner-layer-usings";

    /// <summary>
    /// Checks: files in the web project's Endpoints folder do not use the AWS SDK or Infrastructure namespaces
    /// (Infrastructure.Authentication is allowed, for policy names). Endpoints validate input, send a command or call an
    /// Application interface, and map the result.
    /// Key: "Project/path/File.cs".
    /// Fix: call an Application interface or send a command, and let Infrastructure talk to AWS.
    /// </summary>
    public const string ThinEndpoints = "thin-endpoints";

    /// <summary>
    /// Checks: type names are specific. A name is vague when it is one or two words ending in
    /// Service, Manager, Helper, Factory, Processor, Client, Util or Utils (a leading "I" is ignored).
    /// "S3ToPostgresCopyService" passes; "StorageService", "IStorageService" and "Helper" fail.
    /// Key: "Project:TypeName".
    /// Fix: rename the type to say what it works on and what it does, for example by naming the source, the target and the action.
    /// </summary>
    public const string VagueTypeNames = "vague-type-names";

    /// <summary>
    /// Checks: models do not live with services. A type ending in Dto, Model, Request, Response, Result, Options
    /// or Settings must not sit in a Services folder or in the same file as a type ending in Service.
    /// Key: "Project/path/File.cs".
    /// Fix: move the model to its own file in a models, DTOs or messages folder.
    /// </summary>
    public const string ModelsInServices = "models-in-services";

    /// <summary>
    /// Checks: no folder is named "Persistance". The correct spelling is "Persistence".
    /// Key: "Project:Persistance".
    /// Fix: rename the folder and update the namespaces that use it.
    /// </summary>
    public const string FolderSpelling = "folder-spelling";

    private const string Root = "CadsBridge";
    private const string Core = "Core";
    private const string Application = "Application";
    private const string Infrastructure = "Infrastructure";
    private const string Worker = "Worker";
    private const string Host = "Host";

    // Which layers each layer's project may reference.
    private static readonly Dictionary<string, string[]> s_allowedReferences = new()
    {
        [Core] = [],
        [Application] = [Core],
        [Infrastructure] = [Core, Application],
        [Worker] = [Core, Application, Infrastructure],
        [Host] = [Core, Application, Infrastructure, Worker]
    };

    // Walks up from the test output folder until it finds the solution file.
    public static string FindRepositoryRoot()
    {
        var directory = new DirectoryInfo(AppContext.BaseDirectory);

        while (directory is not null && !File.Exists(Path.Combine(directory.FullName, "CadsBridge.sln")))
        {
            directory = directory.Parent;
        }

        return directory?.FullName
            ?? throw new InvalidOperationException("Could not find CadsBridge.sln above the test output folder.");
    }

    // Reads every production project once, runs all rules and returns the sorted violation keys for each rule.
    // Add new rules to the dictionary below.
    public static IReadOnlyDictionary<string, IReadOnlyList<string>> FindViolations(string repositoryRoot)
    {
        var projects = Directory.EnumerateDirectories(repositoryRoot, Root + "*", SearchOption.TopDirectoryOnly)
            .SelectMany(folder => Directory.EnumerateFiles(folder, "*.csproj", SearchOption.TopDirectoryOnly))
            .Select(path => new Project(Path.GetFileNameWithoutExtension(path), path))
            .ToList();
        var files = projects.SelectMany(ReadSources).ToList();
        var hostNamespaces = FindHostNamespaces(files);

        return new Dictionary<string, IReadOnlyList<string>>
        {
            [ProjectReferences] = Sorted(CheckProjectReferences(projects)),
            [InnerLayerUsings] = Sorted(CheckInnerLayerUsings(files, hostNamespaces)),
            [ThinEndpoints] = Sorted(CheckThinEndpoints(files)),
            [VagueTypeNames] = Sorted(CheckVagueTypeNames(files)),
            [ModelsInServices] = Sorted(CheckModelsInServices(files)),
            [FolderSpelling] = Sorted(CheckFolderSpelling(files))
        };
    }

    private static List<string> Sorted(IEnumerable<string> keys) =>
        [.. keys.Distinct().Order(StringComparer.Ordinal)];

    private static IEnumerable<SourceFile> ReadSources(Project project)
    {
        var folder = Path.GetDirectoryName(project.Path)!;

        foreach (var path in Directory.EnumerateFiles(folder, "*.cs", SearchOption.AllDirectories))
        {
            var relative = Path.GetRelativePath(folder, path).Replace('\\', '/');

            if (relative.StartsWith("bin/", StringComparison.Ordinal) || relative.StartsWith("obj/", StringComparison.Ordinal))
            {
                continue;
            }

            yield return new SourceFile(project, relative, File.ReadAllText(path));
        }
    }

    // The web project's top-level namespaces (Endpoints, Middleware, Setup and so on), so that a using for one can be recognised.
    private static List<string> FindHostNamespaces(List<SourceFile> files) =>
    [
        .. files.Where(file => file.Project.Layer == Host)
            .SelectMany(file => HostNamespace().Matches(file.Text).Select(match => match.Groups["segment"].Value))
            .Where(segment => segment is not (Core or Application or Infrastructure or Worker))
            .Distinct()
    ];

    // Rule: project-references. Compares each .csproj ProjectReference with the allowed list for its layer.
    private static IEnumerable<string> CheckProjectReferences(List<Project> projects)
    {
        foreach (var project in projects)
        {
            if (project.Layer is null)
            {
                yield return $"{project.Name} -> (no layer)";
                continue;
            }

            var allowed = s_allowedReferences[project.Layer].Select(LayerProjectName).ToList();
            var references = XDocument.Load(project.Path)
                .Descendants("ProjectReference")
                .Select(reference => reference.Attribute("Include")!.Value.Replace('\\', '/'))
                .Select(path => Path.GetFileNameWithoutExtension(path));

            foreach (var reference in references.Where(reference => !allowed.Contains(reference)))
            {
                yield return $"{project.Name} -> {reference}";
            }
        }
    }

    // Rule: inner-layer-usings. Only Core and Application files are checked.
    private static IEnumerable<string> CheckInnerLayerUsings(List<SourceFile> files, List<string> hostNamespaces)
    {
        var core = ForbiddenUsing(Core, hostNamespaces);
        var application = ForbiddenUsing(Application, hostNamespaces);

        foreach (var file in files)
        {
            var forbidden = file.Project.Layer switch
            {
                Core => core,
                Application => application,
                _ => null
            };

            if (forbidden is not null && forbidden.IsMatch(file.Text))
            {
                yield return file.Key;
            }
        }
    }

    private static Regex ForbiddenUsing(string layer, List<string> hostNamespaces)
    {
        string[] outer = layer == Core
            ? [Application, Infrastructure, Worker, .. hostNamespaces]
            : [Infrastructure, Worker, .. hostNamespaces];
        var outerNamespaces = string.Join('|', outer.Select(segment => $@"{Root}\.{Regex.Escape(segment)}"));
        var sdks = layer == Core
            ? @"Amazon|Microsoft\.AspNetCore|Microsoft\.Extensions\.Hosting|Serilog|Quartz"
            : @"Amazon|Microsoft\.AspNetCore\.(?!WebUtilities)|Serilog|Quartz";

        return new Regex(
            $@"^\s*(?:global\s+)?using\s+(?:static\s+)?(?:\w+\s*=\s*)?(?:{outerNamespaces}|{sdks})\b",
            RegexOptions.Multiline);
    }

    // Rule: thin-endpoints. Only files in the web project's Endpoints folder are checked.
    private static IEnumerable<string> CheckThinEndpoints(List<SourceFile> files) =>
        files.Where(file => file.Project.Layer == Host && file.IsIn("Endpoints") && DataAccessType().IsMatch(file.Text))
            .Select(file => file.Key);

    // Rule: vague-type-names. Applies to every production project.
    private static IEnumerable<string> CheckVagueTypeNames(List<SourceFile> files) =>
        from file in files
        from name in DeclaredTypes(file)
        where IsVagueName(name)
        select $"{file.Project.Name}:{name}";

    // "S3ToPostgresCopyService" passes; "StorageService", "IStorageService" and "Helper" do not.
    private static bool IsVagueName(string name)
    {
        var bare = InterfacePrefix().Replace(name, string.Empty);
        var words = PascalCaseWord().Matches(bare).Select(match => match.Value).ToList();

        return words.Count is 1 or 2 && GenericSuffix().IsMatch(words[^1]);
    }

    // Rule: models-in-services. A file is flagged if it holds a model type and is in a Services folder or also declares a Service.
    private static IEnumerable<string> CheckModelsInServices(List<SourceFile> files)
    {
        foreach (var file in files)
        {
            var names = DeclaredTypes(file).ToList();
            var models = names.Where(name => ModelSuffix().IsMatch(name)).ToList();
            var mixedWithService = names.Exists(name => name.EndsWith("Service", StringComparison.Ordinal));

            if (models.Count > 0 && (file.IsIn("Services") || mixedWithService))
            {
                yield return file.Key;
            }
        }
    }

    // Rule: folder-spelling. Flags files under a folder called Persistance (one key per project).
    private static IEnumerable<string> CheckFolderSpelling(List<SourceFile> files) =>
        files.Where(file => file.IsIn("Persistance"))
            .Select(file => $"{file.Project.Name}:Persistance");

    // Finds class, interface, record and struct declarations by text, so no compiled code is needed.
    private static IEnumerable<string> DeclaredTypes(SourceFile file) =>
        TypeDeclaration().Matches(file.Text).Select(match => match.Groups["name"].Value);

    private static string LayerProjectName(string layer) => layer == Host ? Root : $"{Root}.{layer}";

    [GeneratedRegex(@"^[ \t]*(?:(?:public|internal|sealed|abstract|static|partial|readonly)[ \t]+)+(?:record[ \t]+(?:class|struct)|class|interface|record|struct)[ \t]+(?<name>\w+)", RegexOptions.Multiline)]
    private static partial Regex TypeDeclaration();

    [GeneratedRegex(@"^\s*namespace\s+CadsBridge\.(?<segment>\w+)", RegexOptions.Multiline)]
    private static partial Regex HostNamespace();

    [GeneratedRegex(@"\bIAmazon\w+\b|^\s*using\s+Amazon\b|^\s*using\s+CadsBridge\.Infrastructure\.(?!Authentication\b)", RegexOptions.Multiline)]
    private static partial Regex DataAccessType();

    [GeneratedRegex(@"^I(?=[A-Z][a-z0-9])")]
    private static partial Regex InterfacePrefix();

    [GeneratedRegex(@"[A-Z]+[0-9]*(?![a-z])|[A-Z][a-z0-9]*")]
    private static partial Regex PascalCaseWord();

    [GeneratedRegex(@"^(?:Service|Manager|Helper|Factory|Processor|Client|Util|Utils)$")]
    private static partial Regex GenericSuffix();

    [GeneratedRegex(@"(?:Dto|Model|Request|Response|Result|Options|Settings)$")]
    private static partial Regex ModelSuffix();

    private sealed record Project(string Name, string Path)
    {
        // The layer comes from the project name: CadsBridge is the web project, CadsBridge.Core is Core, and so on.
        public string? Layer => Name == Root
            ? Host
            : Name.StartsWith(Root + ".", StringComparison.Ordinal) && s_allowedReferences.ContainsKey(Name[(Root.Length + 1)..])
                ? Name[(Root.Length + 1)..]
                : null;
    }

    private sealed record SourceFile(Project Project, string RelativePath, string Text)
    {
        public string Key => $"{Project.Name}/{RelativePath}";

        public bool IsIn(string folder) => $"/{RelativePath}".Contains($"/{folder}/", StringComparison.Ordinal);
    }
}