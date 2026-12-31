using FluentAssertions;

namespace CadsBridge.Tests.Unit.Architecture;

/// <summary>
/// Runs every source-text rule in <see cref="ArchitectureRules"/> and compares the result with <see cref="KnownExceptions"/>.
/// <para>
/// If "ThereAreNoNewViolations" fails: your change breaks a rule. The message lists each offending key
/// (a project and type, or a project and file). Fix the code. Each rule is explained on its constant in
/// <see cref="ArchitectureRules"/> and in architecture-review/references/rules.md. Do not add the key to
/// <see cref="KnownExceptions"/> unless the lead developer approves.
/// </para>
/// <para>
/// If "ThenItStillApplies" fails: you fixed an old breach. Delete the entry from <see cref="KnownExceptions"/>
/// so the breach cannot come back.
/// </para>
/// <para>
/// To add a rule: add a constant, a Check method and a dictionary entry in <see cref="ArchitectureRules"/>,
/// add an InlineData line to both theories below, and add an entry (it can be empty) to <see cref="KnownExceptions"/>.
/// </para>
/// </summary>
public class ArchitectureTests
{
    // The source is scanned once and shared by every case below.
    private static readonly Lazy<IReadOnlyDictionary<string, IReadOnlyList<string>>> s_violations =
        new(() => ArchitectureRules.FindViolations(ArchitectureRules.FindRepositoryRoot()));

    // Fails when code breaks a rule and the breach is not already listed in KnownExceptions.
    [Theory]
    [InlineData(ArchitectureRules.ProjectReferences)]
    [InlineData(ArchitectureRules.InnerLayerUsings)]
    [InlineData(ArchitectureRules.ThinEndpoints)]
    [InlineData(ArchitectureRules.VagueTypeNames)]
    [InlineData(ArchitectureRules.ModelsInServices)]
    [InlineData(ArchitectureRules.FolderSpelling)]
    public void GivenAnArchitectureRule_ThenThereAreNoNewViolations(string rule)
    {
        var newViolations = s_violations.Value[rule].Except(KnownExceptions.ByRule[rule]);

        newViolations.Should().BeEmpty("the '{0}' rule applies to new code (see architecture-review)", rule);
    }

    // Fails when a KnownExceptions entry no longer matches a real breach, so fixed items must be removed.
    [Theory]
    [InlineData(ArchitectureRules.ProjectReferences)]
    [InlineData(ArchitectureRules.InnerLayerUsings)]
    [InlineData(ArchitectureRules.ThinEndpoints)]
    [InlineData(ArchitectureRules.VagueTypeNames)]
    [InlineData(ArchitectureRules.ModelsInServices)]
    [InlineData(ArchitectureRules.FolderSpelling)]
    public void GivenAKnownException_ThenItStillApplies(string rule)
    {
        var fixedEntries = KnownExceptions.ByRule[rule].Except(s_violations.Value[rule]);

        fixedEntries.Should().BeEmpty("fixed '{0}' entries must be removed from KnownExceptions", rule);
    }
}