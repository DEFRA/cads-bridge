using System.Text.RegularExpressions;

namespace CadsBridge.Infrastructure.TestSupport.Constants;

public static partial class TestSupportConstants
{
    [GeneratedRegex(@"^CTSM_CADS_ETE_[a-zA-Z0-9\-_]+\.(csv|CSV)$", RegexOptions.CultureInvariant, 1000)]
    public static partial Regex ValidE2EFilenamePattern();

    public const string FilenameFormatErrorMessage = "Must be a valid ETE CTSM filename";

    public const string DataRecordPrefix = "D|";
}