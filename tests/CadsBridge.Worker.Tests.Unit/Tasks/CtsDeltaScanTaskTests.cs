using CadsBridge.Application.DataLoad.Services;
using CadsBridge.Infrastructure.DataLoad.Configuration;
using CadsBridge.Testing.Support.Utilities.Logging;
using CadsBridge.Worker.Tasks;
using FluentAssertions;
using Microsoft.Extensions.Logging;
using Moq;

namespace CadsBridge.Worker.Tests.Unit.Tasks;

public class CtsDeltaScanTaskTests
{
    private readonly Mock<IFileDiscoveryService> _fileDiscoveryServiceMock = new();
    private readonly Mock<ILogger<CtsDeltaFileScanTask>> _loggerMock = new Mock<ILogger<CtsDeltaFileScanTask>>().EnableAllLogLevels();

    private const string Prefix = "cads/cts/daily";
    private const string DestinationPrefix = "import/cts/daily";
    private const string ValidFileName = "CTSM_UKV_PROD_DELTA_######_CT_REGISTERED_ANIMALS_2026-02-22-074603.csv";
    private string ValidObjectKey = $"{Prefix}/{ValidFileName}";

    private const string TodayPrefix = "cads/cts/daily/2026-12-08";
    private const string YesterdayPrefix = "cads/cts/daily/2026-12-07";

    private readonly DataLoadConfiguration _config = new();
    private TimeProvider _timeProvider = new FixedTimeProvider(DateTimeOffset.Parse("2026-12-08T10:00:00Z"));

    private CtsDeltaFileScanTask CreateSut(List<string> fileNames)
    {
        _fileDiscoveryServiceMock
            .Setup(x => x.GetFileNames(Prefix, TestContext.Current.CancellationToken))
            .ReturnsAsync(fileNames);
        // Register the catch-all first: Moq gives precedence to the most-recently configured matching setup
        _fileDiscoveryServiceMock
            .Setup(x => x.IsFileValid(It.IsAny<string>(), TestContext.Current.CancellationToken))
            .ReturnsAsync(false);
        _fileDiscoveryServiceMock
            .Setup(x => x.IsFileValid(ValidFileName, TestContext.Current.CancellationToken))
            .ReturnsAsync(true);
        return new CtsDeltaFileScanTask(_fileDiscoveryServiceMock.Object, _config, _timeProvider, _loggerMock.Object);
    }

    private sealed class FixedTimeProvider(DateTimeOffset now) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => now;
    }

    [Fact]
    public async Task RunAsync_CallsFileDiscovery_WithCancellationToken()
    {
        // Arrange
        _fileDiscoveryServiceMock
            .Setup(x => x.GetFileNames(Prefix, TestContext.Current.CancellationToken))
            .ReturnsAsync([]);

        var sut = CreateSut(new List<string>());

        // Act
        await sut.RunAsync(TestContext.Current.CancellationToken);

        // Assert
        _fileDiscoveryServiceMock.Verify(
            x => x.GetFileNames(Prefix, TestContext.Current.CancellationToken),
            Times.Once);
    }

    [Fact]
    public async Task RunAsync_Gets_InvalidFileNames()
    {
        // Arrange
        var fileNames = new List<string> { "invalid1.csv", "invalid2.txt", "invalid2.csv" };

        var sut = CreateSut(fileNames);

        // Act
        await sut.RunAsync(TestContext.Current.CancellationToken);

        // Assert
        _fileDiscoveryServiceMock.Verify(
            x => x.GetFileNames(Prefix, TestContext.Current.CancellationToken),
            Times.Once);

        _fileDiscoveryServiceMock.Verify(
            x => x.IsFileValid(It.IsAny<string>(), TestContext.Current.CancellationToken),
            Times.Never);
    }

    [Fact]
    public async Task RunAsync_Gets_ValidFileName()
    {
        // Arrange
        var fileNames = new List<string> { ValidFileName };

        var sut = CreateSut(fileNames);

        // Act
        await sut.RunAsync(TestContext.Current.CancellationToken);

        // Assert
        _fileDiscoveryServiceMock.Verify(
            x => x.GetFileNames(Prefix, TestContext.Current.CancellationToken),
            Times.Once);

        _fileDiscoveryServiceMock.Verify(
            x => x.IsFileValid(It.IsAny<string>(), TestContext.Current.CancellationToken),
            Times.Once);
    }

    [Fact]
    public async Task RunAsync_EnqueuesValidFile_WhenFileIsValid()
    {
        // Arrange
        var objectKeys = new List<string> { ValidObjectKey };
        var sut = CreateSut(objectKeys);

        // Act
        await sut.RunAsync(TestContext.Current.CancellationToken);

        // Assert
        _fileDiscoveryServiceMock.Verify(
            x => x.EnQueueFileImportMessages(
                It.Is<IReadOnlyList<string>>(list => list.Count == 1 && list[0] == ValidObjectKey),
                DestinationPrefix,
                TestContext.Current.CancellationToken),
            Times.Once);
    }

    [Fact]
    public async Task RunAsync_DoesNotEnqueue_WhenAllValidFilesAreFilteredOutByIsFileValid()
    {
        // Arrange - a valid CTSM bulk filename, but the discovery service reports it as already processed
        const string alreadyProcessedFile = "CTSM_UKV_PROD_DELTA_ABC_0001_CT_OTHER_2026-02-22-074603.csv";
        var fileNames = new List<string> { alreadyProcessedFile };
        var sut = CreateSut(fileNames);

        // Act
        await sut.RunAsync(TestContext.Current.CancellationToken);

        // Assert
        _fileDiscoveryServiceMock.Verify(
            x => x.IsFileValid(alreadyProcessedFile, TestContext.Current.CancellationToken),
            Times.Once);

        _fileDiscoveryServiceMock.Verify(
            x => x.EnQueueFileImportMessages(It.IsAny<IReadOnlyList<string>>(), It.IsAny<string>(), It.IsAny<CancellationToken>()),
            Times.Never);
    }

    [Fact]
    public async Task RunAsync_EnqueuesOnlyValidFiles_WhenMixOfValidAndInvalidFilesReturned()
    {
        // Arrange
        const string ignoredFile = "CTSM_UKV_PROD_DELTA_ABC_0001_CT_OTHER_2026-02-22-074603.csv";
        var fileNames = new List<string> { ValidFileName, ignoredFile };
        var sut = CreateSut(fileNames);

        // Act
        await sut.RunAsync(TestContext.Current.CancellationToken);

        // Assert
        _fileDiscoveryServiceMock.Verify(
            x => x.EnQueueFileImportMessages(
                It.Is<IReadOnlyList<string>>(list => list.Count == 1 && list[0] == ValidFileName),
                DestinationPrefix,
                TestContext.Current.CancellationToken),
            Times.Once);
    }

    [Fact]
    public async Task RunAsync_ListsTodayAndYesterdayDateFolders_WhenDeltaScanByDateFolderIsOn()
    {
        // Arrange
        _config.DeltaScanByDateFolder = true;
        var calls = CaptureListedPrefixes();
        var sut = CreateSut([]);

        // Act
        await sut.RunAsync(TestContext.Current.CancellationToken);

        // Assert
        calls.Should().Equal(TodayPrefix, YesterdayPrefix);
    }

    [Fact]
    public async Task RunAsync_UsesUtcDate_WhenDeltaScanByDateFolderIsOn()
    {
        // Arrange
        _config.DeltaScanByDateFolder = true;
        _timeProvider = new FixedTimeProvider(DateTimeOffset.Parse("2026-12-09T00:30:00+01:00"));
        var calls = CaptureListedPrefixes();
        var sut = CreateSut([]);

        // Act
        await sut.RunAsync(TestContext.Current.CancellationToken);

        // Assert
        calls.Should().Equal(TodayPrefix, YesterdayPrefix);
    }

    [Theory]
    [InlineData(1, new[] { "cads/cts/daily/2026-12-08" })]
    [InlineData(3, new[] { "cads/cts/daily/2026-12-08", "cads/cts/daily/2026-12-07", "cads/cts/daily/2026-12-06" })]
    public async Task RunAsync_HonoursLookbackDays_WhenDeltaScanByDateFolderIsOn(int lookbackDays, string[] expected)
    {
        // Arrange
        _config.DeltaScanByDateFolder = true;
        _config.DeltaScanLookbackDays = lookbackDays;
        var calls = CaptureListedPrefixes();
        var sut = CreateSut([]);

        // Act
        await sut.RunAsync(TestContext.Current.CancellationToken);

        // Assert
        calls.Should().Equal(expected);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public async Task RunAsync_Throws_WhenLookbackDaysIsBelowOne(int lookbackDays)
    {
        // Arrange
        _config.DeltaScanByDateFolder = true;
        _config.DeltaScanLookbackDays = lookbackDays;
        var sut = CreateSut([]);

        // Act
        var act = () => sut.RunAsync(TestContext.Current.CancellationToken);

        // Assert
        await act.Should().ThrowAsync<InvalidOperationException>().WithMessage("*DeltaScanLookbackDays*");
        _fileDiscoveryServiceMock.Verify(
            x => x.GetFileNames(It.IsAny<string?>(), It.IsAny<CancellationToken>()),
            Times.Never);
    }

    [Fact]
    public async Task RunAsync_MergesKeysFromAllDateFolders_AndNeverListsFlatFolder_WhenDeltaScanByDateFolderIsOn()
    {
        // Arrange
        _config.DeltaScanByDateFolder = true;
        var todayKey = $"{TodayPrefix}/{ValidFileName}";
        var yesterdayKey = $"{YesterdayPrefix}/{ValidFileName}";
        var sut = CreateSut([]);
        _fileDiscoveryServiceMock
            .Setup(x => x.GetFileNames(TodayPrefix, TestContext.Current.CancellationToken))
            .ReturnsAsync([todayKey, todayKey]);
        _fileDiscoveryServiceMock
            .Setup(x => x.GetFileNames(YesterdayPrefix, TestContext.Current.CancellationToken))
            .ReturnsAsync([yesterdayKey]);

        // Act
        await sut.RunAsync(TestContext.Current.CancellationToken);

        // Assert
        _fileDiscoveryServiceMock.Verify(
            x => x.GetFileNames(Prefix, It.IsAny<CancellationToken>()),
            Times.Never);
        _fileDiscoveryServiceMock.Verify(
            x => x.EnQueueFileImportMessages(
                It.Is<IReadOnlyList<string>>(list => list.Count == 2 && list[0] == todayKey && list[1] == yesterdayKey),
                DestinationPrefix,
                TestContext.Current.CancellationToken),
            Times.Once);
    }

    private List<string?> CaptureListedPrefixes()
    {
        var calls = new List<string?>();
        _fileDiscoveryServiceMock
            .Setup(x => x.GetFileNames(It.IsAny<string?>(), TestContext.Current.CancellationToken))
            .Callback<string?, CancellationToken>((p, _) => calls.Add(p))
            .ReturnsAsync([]);
        return calls;
    }
}