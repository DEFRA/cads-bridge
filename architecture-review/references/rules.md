# CADS Bridge architecture rules

CADS Bridge is one application built in Clean/Onion layers. It is not a modular monolith: there are no modules and no
shared BuildingBlocks projects. Shared code lives in the layer that owns it.

Items marked **[test]** are enforced by `tests/CadsBridge.Tests.Unit/Architecture`.
Items marked **[review]** need judgement.

## 1. Dependencies point inwards

| Project | May reference |
|---|---|
| `CadsBridge.Core` | nothing |
| `CadsBridge.Application` | Core |
| `CadsBridge.Infrastructure` | Core, Application |
| `CadsBridge.Worker` | Core, Application, Infrastructure |
| `CadsBridge` (web) | all of the above |

- **[test]** Project references follow the table. A new project in the repository root is reported until it is given a layer in `ArchitectureRules.cs`.
- **[test]** Core and Application do not import outer-layer namespaces, or Amazon, ASP.NET Core, Serilog or Quartz.
  Core also avoids `Microsoft.Extensions.Hosting`. Use `Microsoft.Extensions.Logging` for logging.
  `Microsoft.AspNetCore.WebUtilities` is allowed in Application.
- **[test]** The same limits hold for compiled types, so fully qualified use is caught too.
- **[review]** A new NuGet package in Core or Application is justified. Packages for AWS, logging sinks and hosting belong in Infrastructure, Worker or the web project.

## 2. Where things live

| Thing | Location |
|---|---|
| Interface for something outside the process (S3, SQS, the CADS Data Service API, the file system, locks) | Application, or Core if the domain needs it |
| Implementation of that interface, and every use of an AWS SDK type | Infrastructure |
| Interface used only inside Infrastructure (for example `IFileImportApiService`) | Infrastructure |
| Domain types, domain exceptions and business rules | Core |
| Use cases: commands, command handlers, messages, jobs | Application |
| Models that use cases pass around | Application |
| Options and configuration classes | Infrastructure, beside the thing they configure |
| HTTP request and response types, validators, endpoint mapping | web project, `Endpoints` folder |
| Middleware, authentication scheme setup, host startup | web project |
| Scheduled jobs and the tasks they run | Worker |
| Background services, queue pollers and publishers | Infrastructure |
| Fakes used for local runs | Infrastructure, in a `Fakes` folder |

- **[review]** Follow the table above. Where a feature already has an `Abstractions` folder, put its interfaces there.
- **[review]** Each layer registers its own services in `Setup/ServiceCollectionExtensions.cs`. New services are registered there, not in `Program.cs`.
- **[test]** Models (`*Dto`, `*Model`, `*Request`, `*Response`, `*Result`, `*Options`, `*Settings`) do not sit in a `Services` folder or share a file with a service.
- **[test]** Endpoints do not use the AWS SDK or Infrastructure namespaces (`Infrastructure.Authentication` is allowed, for policy names).
- **[review]** Endpoints only validate input, send a command or call an Application interface, and map the result.
- **[review]** Interfaces in Application use their own small models, not AWS types such as `Message`, so that Application stays free of the SDK.

## 3. Naming

- **[test]** A single word plus `Service`, `Manager`, `Helper`, `Factory`, `Processor`, `Client` or `Utils` is not enough.
  `QueueClient` fails; `CsvDataFileSplitterService` passes.
- **[review]** The name says what the class works on and what it does, and still matches after the change.
- **[test]** The folder is spelled `Persistence`.

## 4. Commands, rules and exceptions

- **[test]** Commands end in `Command`, business rules in `Rule`, exceptions in `Exception`.
- **[test]** Handlers use `ICommandHandler`, not MediatR's `IRequestHandler` directly.
- **[test]** Commands have no public setters; use `init`, constructor parameters or a record.
- **[test]** Business rules live in Core or Application. A rule does no I/O, so it can be tested without mocks.
- **[review]** Handler names say what the command does.