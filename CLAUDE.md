# CADS Bridge

Data ingestion service for the CADS platform. One .NET 10 application in Clean/Onion layers. It is not a modular monolith.

## Layout

- `CadsBridge.Core`: domain types, exceptions, business rules. References nothing.
- `CadsBridge.Application`: commands, handlers, messages, jobs and the interfaces for anything outside the process. References Core.
- `CadsBridge.Infrastructure`: implementations (AWS S3 and SQS, API clients, authentication, encryption, background services). References Core and Application.
- `CadsBridge.Worker`: scheduled jobs. References Infrastructure.
- `CadsBridge`: the web project (endpoints, middleware, startup).
- `tests/`: unit, component and integration tests.

## Architecture rules

Read `architecture-review/references/rules.md` before adding or moving code. To review a change, follow `architecture-review/SKILL.md`.
The rules are enforced by `tests/CadsBridge.Tests.Unit/Architecture`. Existing breaches are in `KnownExceptions.cs`.
Do not add to that file to make a test pass.

## Checks to run before a PR

    dotnet build CadsBridge.sln -warnaserror
    dotnet format CadsBridge.sln --verify-no-changes
    dotnet test CadsBridge.sln --filter Dependence!=testcontainers

Integration tests (Docker needed):

    dotnet test CadsBridge.sln --filter Dependence=testcontainers -p:BuildInParallel=false

## Style

`.editorconfig` sets LF line endings and no final newline. Use `var`. Follow the existing file-scoped namespaces and primary constructors.