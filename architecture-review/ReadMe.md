# Architecture rules

The rules (layers, specific names, where interfaces, implementations and models live, shared versus module entities) are written once and used two ways: a review skill for PRs and agents, and tests that fail the build.

| Piece | Where |
|---|---|
| Agent entry point | `CLAUDE.md` |
| Review skill and the rules | `architecture-review/SKILL.md`, `architecture-review/references/rules.md` |
| Tests | `tests/CadsBridge.Tests.Unit/Architecture/` |
| Existing breaches, listed so they do not block | `KnownExceptions.cs` |

## Run the tests:

```
dotnet test tests/CadsBridge.Tests.Unit --filter FullyQualifiedName~Architecture
```

### Understand the failures

Ask Claude: “Review my branch against architecture-review/SKILL.md.”

It reports each rule hit with the file and the rule it breaks.
