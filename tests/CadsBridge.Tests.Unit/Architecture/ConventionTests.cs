using CadsBridge.Application.Commands;
using CadsBridge.Core.Domain.BusinessRules;
using FluentAssertions;
using MediatR;
using NetArchTest.Rules;
using System.Reflection;
using System.Runtime.CompilerServices;

namespace CadsBridge.Tests.Unit.Architecture;

/// <summary>
/// Rules that need compiled types. Current violations are listed in <see cref="KnownExceptions"/>.
/// <para>
/// These tests load every CadsBridge assembly in the test output folder (test and test-support assemblies are skipped)
/// and inspect the types with reflection and NetArchTest. A failure lists full type names.
/// </para>
/// <para>
/// If a test says a new type breaks a rule, fix the type; the fix for each rule is given on its constant below and in
/// <see cref="KnownExceptions"/>. If it says an entry is fixed, delete that entry from <see cref="KnownExceptions"/>.
/// </para>
/// </summary>
public class ConventionTests
{
    /// <summary>
    /// Checks: types depend only on what their layer allows. Core depends on no other layer and none of the Amazon, ASP.NET Core
    /// HTTP, hosting, Serilog or Quartz libraries. Application depends on Core only, and not on Amazon, ASP.NET Core HTTP,
    /// Serilog or Quartz. Infrastructure does not depend on Worker or the web project. Worker does not depend on the web project.
    /// Inner layers define interfaces; outer layers implement them.
    /// Fix: move the type to the layer that owns it, or depend on an interface declared in the inner layer.
    /// </summary>
    public const string InnerLayerDependencies = "inner-layer-dependencies";

    /// <summary>
    /// Checks: every class that implements IBusinessRule has a name ending in "Rule".
    /// Fix: rename the class, for example DestinationTableNameIsValid becomes DestinationTableNameRule.
    /// </summary>
    public const string BusinessRuleNames = "business-rule-names";

    /// <summary>
    /// Checks: every class that implements IBusinessRule lives in Core or Application, because a business rule has no I/O.
    /// Fix: move the class to Core, beside BusinessRuleChecker.
    /// </summary>
    public const string BusinessRulePlacement = "business-rule-placement";

    /// <summary>
    /// Checks: every class that implements ICommand has a name ending in "Command".
    /// Fix: rename the command and its handler.
    /// </summary>
    public const string CommandNames = "command-names";

    /// <summary>
    /// Checks: handlers use the shared ICommandHandler abstraction, not MediatR IRequestHandler directly.
    /// Fix: implement ICommandHandler.
    /// </summary>
    public const string DirectRequestHandlers = "direct-request-handlers";

    /// <summary>
    /// Checks: commands have no public setters. An init setter is allowed.
    /// Fix: use init or constructor parameters (a record works well).
    /// </summary>
    public const string MutableCommands = "mutable-commands";

    /// <summary>
    /// Checks: every class that derives from Exception has a name ending in "Exception".
    /// Fix: rename the class.
    /// </summary>
    public const string ExceptionNames = "exception-names";

    private const string Core = "CadsBridge.Core";
    private const string Application = "CadsBridge.Application";
    private const string Infrastructure = "CadsBridge.Infrastructure";
    private const string Worker = "CadsBridge.Worker";
    private const string Host = "CadsBridge";

    // Production assemblies only: names starting CadsBridge, minus test and test-support assemblies.
    private static readonly IReadOnlyList<Assembly> s_assemblies =
    [
        .. Directory.EnumerateFiles(AppContext.BaseDirectory, "CadsBridge*.dll")
            .Select(path => Path.GetFileNameWithoutExtension(path))
            .Where(name => !name.Contains(".Tests", StringComparison.Ordinal)
                && !name.Contains(".Testing.", StringComparison.Ordinal))
            .Select(name => Assembly.Load(name))
    ];

    // Concrete classes only, so interfaces and abstract base types are not judged by the naming rules.
    private static readonly IReadOnlyList<Type> s_concreteTypes =
    [
        .. s_assemblies.SelectMany(assembly => assembly.GetTypes())
            .Where(type => type.IsClass && !type.IsAbstract)
    ];

    // The web project's top-level namespaces (CadsBridge.Endpoints, CadsBridge.Setup and so on), found from its types.
    private static readonly string[] s_hostNamespaces =
    [
        .. s_assemblies.Where(assembly => assembly.GetName().Name == Host)
            .SelectMany(assembly => assembly.GetTypes())
            .Select(type => type.Namespace)
            .Where(name => name?.StartsWith(Host + ".", StringComparison.Ordinal) == true)
            .Select(name => string.Join('.', name!.Split('.').Take(2)))
            .Where(name => name is not (Core or Application or Infrastructure or Worker))
            .Distinct()
    ];

    // Rule: inner-layer-dependencies. Uses NetArchTest to look at the dependencies of each assembly.
    [Fact]
    public void GivenALayer_ThenItDoesNotDependOnOuterLayersOrSdksItShouldNotUse()
    {
        string[] hostingAndWeb = ["Microsoft.AspNetCore.Http", "Microsoft.AspNetCore.Builder", "Microsoft.AspNetCore.Mvc", "Microsoft.AspNetCore.Routing"];
        string[] sdks = ["Amazon", "Serilog", "Quartz"];

        var failing = FailingDependencies(Core, [Application, Infrastructure, Worker, .. s_hostNamespaces, .. sdks, .. hostingAndWeb, "Microsoft.Extensions.Hosting"])
            .Concat(FailingDependencies(Application, [Infrastructure, Worker, .. s_hostNamespaces, .. sdks, .. hostingAndWeb]))
            .Concat(FailingDependencies(Infrastructure, [Worker, .. s_hostNamespaces]))
            .Concat(FailingDependencies(Worker, [.. s_hostNamespaces]));

        AssertMatchesKnown(InnerLayerDependencies, failing);
    }

    // Rule: business-rule-names.
    [Fact]
    public void GivenABusinessRule_ThenItsNameEndsWithRule()
    {
        var result = Types.InAssemblies(s_assemblies)
            .That().ImplementInterface(typeof(IBusinessRule))
            .Should().HaveNameEndingWith("Rule")
            .GetResult();

        AssertMatchesKnown(BusinessRuleNames, result.FailingTypeNames ?? []);
    }

    // Rule: business-rule-placement. A rule in Core or Application has no I/O, so it can be tested without mocks.
    [Fact]
    public void GivenABusinessRule_ThenItLivesInCoreOrApplication()
    {
        var rules = s_concreteTypes.Where(type => typeof(IBusinessRule).IsAssignableFrom(type)).ToList();

        rules.Should().NotBeEmpty();
        AssertMatchesKnown(BusinessRulePlacement, rules
            .Where(type => type.Namespace?.StartsWith(Core, StringComparison.Ordinal) != true
                && type.Namespace?.StartsWith(Application, StringComparison.Ordinal) != true)
            .Select(FullName));
    }

    // Rule: command-names. There are no known exceptions, so any failure is a new breach: rename the command.
    [Fact]
    public void GivenACommand_ThenItsNameEndsWithCommand()
    {
        var commands = Implementing(typeof(ICommand<>));

        commands.Should().NotBeEmpty();
        AssertMatchesKnown(CommandNames, commands
            .Where(type => !BaseName(type).EndsWith("Command", StringComparison.Ordinal))
            .Select(FullName));
    }

    // Rule: direct-request-handlers. ICommandHandler is itself a MediatR handler, so it is allowed.
    [Fact]
    public void GivenAMediatRHandler_ThenItUsesTheCommandHandlerAbstraction()
    {
        var handlers = Implementing(typeof(IRequestHandler<,>));

        handlers.Should().NotBeEmpty();
        AssertMatchesKnown(DirectRequestHandlers, handlers
            .Where(type => !type.GetInterfaces().Any(i => i.IsGenericType && i.GetGenericTypeDefinition() == typeof(ICommandHandler<,>)))
            .Select(FullName));
    }

    // Rule: mutable-commands.
    [Fact]
    public void GivenACommand_ThenItHasNoPublicSetters()
    {
        var commands = Implementing(typeof(ICommand<>));

        AssertMatchesKnown(MutableCommands, commands.Where(HasPublicSetter).Select(FullName));
    }

    // Rule: exception-names. Abstract base exceptions are included.
    [Fact]
    public void GivenAnException_ThenItsNameEndsWithException()
    {
        var exceptions = s_assemblies.SelectMany(assembly => assembly.GetTypes())
            .Where(type => type.IsClass && typeof(Exception).IsAssignableFrom(type))
            .ToList();

        exceptions.Should().NotBeEmpty();
        AssertMatchesKnown(ExceptionNames, exceptions
            .Where(type => !BaseName(type).EndsWith("Exception", StringComparison.Ordinal))
            .Select(FullName));
    }

    private static IEnumerable<string> FailingDependencies(string assemblyName, string[] forbidden)
    {
        var assembly = s_assemblies.Single(candidate => candidate.GetName().Name == assemblyName);

        var result = Types.InAssembly(assembly)
            .ShouldNot().HaveDependencyOnAny(forbidden)
            .GetResult();

        return result.FailingTypeNames ?? [];
    }

    private static List<Type> Implementing(Type openInterface) =>
    [
        .. s_concreteTypes.Where(type => type.GetInterfaces()
            .Any(i => i.IsGenericType && i.GetGenericTypeDefinition() == openInterface))
    ];

    private static bool HasPublicSetter(Type type) =>
        type.GetProperties(BindingFlags.Public | BindingFlags.Instance | BindingFlags.DeclaredOnly)
            .Any(property => property.SetMethod is { IsPublic: true } setter
                && !setter.ReturnParameter.GetRequiredCustomModifiers().Contains(typeof(IsExternalInit)));

    private static string BaseName(Type type) => type.Name.Split('`')[0];

    private static string FullName(Type type) => NormaliseName(type.FullName!);

    // Generic types end in `1 and compiler-generated closures are nested with a plus sign; both are reported as the outer type.
    private static string NormaliseName(string name) => name.Split('`')[0].Split('+')[0];

    // Compares in both directions: a failing type missing from KnownExceptions is a new breach (fix the code),
    // and a listed type that no longer fails is a fixed breach (delete the entry).
    private static void AssertMatchesKnown(string rule, IEnumerable<string> failing)
    {
        var found = failing.Select(NormaliseName).Distinct().Order(StringComparer.Ordinal).ToList();
        var known = KnownExceptions.ByRule[rule];

        found.Except(known).Should().BeEmpty("the '{0}' rule applies to new code (see architecture-review)", rule);
        known.Except(found).Should().BeEmpty("fixed '{0}' entries must be removed from KnownExceptions", rule);
    }
}