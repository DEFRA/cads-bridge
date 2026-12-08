using System.Text.RegularExpressions;

namespace CadsBridge.Infrastructure.DataLoad.Services.Testing;

public static partial class TestingConstants
{
    [GeneratedRegex(@"^CTSM_CADS_ETE_[a-zA-Z0-9\-_]+\.(csv|CSV)$", RegexOptions.CultureInvariant, 1000)]
    public static partial Regex ValidE2EFilenamePattern();

    public const string FilenameFormatErrorMessage = "Must be a valid ETE CTSM filename";
}