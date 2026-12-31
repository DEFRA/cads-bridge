namespace CadsBridge.Tests.Unit.Architecture;

/// <summary>
/// Violations that existed when the rules were introduced. Only the lead developer approves additions.
/// Remove an entry once it is fixed: the tests fail on entries that no longer apply.
/// <para>
/// How to use this file: each entry is a key produced by the rule named above it (the key format is on the rule's
/// constant in <see cref="ArchitectureRules"/> or <see cref="ConventionTests"/>). The comment above each rule says what it
/// checks, why the entries exist and how to fix them. An empty list means the rule has no known breaches.
/// </para>
/// </summary>
public static class KnownExceptions
{
    public static readonly IReadOnlyDictionary<string, string[]> ByRule = new Dictionary<string, string[]>
    {
        // project-references: a project references a layer it should not. No known breaches.
        [ArchitectureRules.ProjectReferences] = [],

        // inner-layer-usings: Core or Application imports an outer layer or an SDK namespace.
        // Why: the correlation id middleware, extensions and Serilog enricher sit in Core. Three Application interfaces
        // take AWS SQS and S3 types in their signatures.
        // Fix: move the web and Serilog pieces to the web project or Infrastructure (CorrelationIdContext can stay in Core).
        // For the interfaces, define a small model in Application and map to the AWS type in Infrastructure.
        [ArchitectureRules.InnerLayerUsings] =
        [
            "CadsBridge.Application/Messaging/Observers/IQueuePollerObserver.cs",
            "CadsBridge.Application/Messaging/Services/IQueueAdminService.cs",
            "CadsBridge.Application/Storage/Transfer/ITransferUtilityAdapter.cs",
            "CadsBridge.Core/Correlation/CorrelationIdEnricher.cs",
            "CadsBridge.Core/Correlation/CorrelationIdExtensions.cs",
            "CadsBridge.Core/Correlation/CorrelationIdMiddleware.cs"
        ],

        // thin-endpoints: an endpoint file uses Infrastructure types directly.
        // Why: the test support endpoints use the Infrastructure storage clients, filename parser and constants.
        // Fix: call ITestFileManagementService or ITestFileUploadService from Application, and move the parser and
        // constants the endpoints need to Application. Then delete the entries.
        [ArchitectureRules.ThinEndpoints] =
        [
            "CadsBridge/Endpoints/TestSupport/TestSupportEndpointExtensions.cs",
            "CadsBridge/Endpoints/TestSupport/Validators/DeleteFilesRequestValidator.cs",
            "CadsBridge/Endpoints/TestSupport/Validators/GetInternalFilesRequestValidator.cs"
        ],

        // vague-type-names: a type has a vague name (one or two words ending in Service, Manager, Client, Factory and so on).
        // Why: the names pre-date the rule. Rename each one when the code is next worked on, to say what it works on.
        // Example: IQueueClient could name the queue it wraps. Rename the interface and its implementations together,
        // then delete the entries.
        [ArchitectureRules.VagueTypeNames] =
        [
            "CadsBridge.Application:IQueueClient",
            "CadsBridge.Application:IStorageClient",
            "CadsBridge.Infrastructure:IMessageFactory",
            "CadsBridge.Infrastructure:MessageFactory",
            "CadsBridge.Infrastructure:StsClient"
        ],

        // models-in-services: a model type sits in a Services folder or in the same file as a service. No known breaches.
        [ArchitectureRules.ModelsInServices] = [],

        // folder-spelling: a folder is named "Persistance". No known breaches.
        [ArchitectureRules.FolderSpelling] = [],

        // Everything below is checked by ConventionTests, which inspects compiled types. Keys are full type names.
        //
        // inner-layer-dependencies: a type depends on an outer layer or an SDK that its layer should not use.
        // Why: the same types as the inner-layer-usings entries above.
        // Fix: as for inner-layer-usings. Delete the entry once the type no longer depends on it.
        [ConventionTests.InnerLayerDependencies] =
        [
            "CadsBridge.Application.Messaging.Observers.IQueuePollerObserver",
            "CadsBridge.Application.Messaging.Services.IQueueAdminService",
            "CadsBridge.Application.Storage.Transfer.ITransferUtilityAdapter",
            "CadsBridge.Core.Correlation.CorrelationIdEnricher",
            "CadsBridge.Core.Correlation.CorrelationIdExtensions",
            "CadsBridge.Core.Correlation.CorrelationIdMiddleware"
        ],

        // business-rule-names: a class implementing IBusinessRule has a name that does not end in "Rule".
        // Fix: rename it (DestinationTableNameIsValid becomes DestinationTableNameRule), then delete the entry.
        [ConventionTests.BusinessRuleNames] =
        [
            "CadsBridge.Infrastructure.DataLoad.DestinationTableNameIsValid"
        ],

        // business-rule-placement: a business rule sits outside Core and Application.
        // Why: DestinationTableNameIsValid is in Infrastructure, although it only checks a FileImport from Core.
        // Fix: move it to Core, beside BusinessRuleChecker, then delete the entry.
        [ConventionTests.BusinessRulePlacement] =
        [
            "CadsBridge.Infrastructure.DataLoad.DestinationTableNameIsValid"
        ],

        // command-names: a class implementing ICommand has a name that does not end in "Command". No known breaches.
        [ConventionTests.CommandNames] = [],

        // direct-request-handlers: a handler implements MediatR IRequestHandler directly. No known breaches.
        [ConventionTests.DirectRequestHandlers] = [],

        // mutable-commands: a command has a public setter. No known breaches.
        [ConventionTests.MutableCommands] = [],

        // exception-names: a class deriving from Exception has a name that does not end in "Exception". No known breaches.
        [ConventionTests.ExceptionNames] = []
    };
}