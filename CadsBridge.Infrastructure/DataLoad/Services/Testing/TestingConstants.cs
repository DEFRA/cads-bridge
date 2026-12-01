using System.Text.RegularExpressions;

namespace CadsBridge.Infrastructure.DataLoad.Services.Testing;

public static partial class TestingConstants
{
    [GeneratedRegex(
        @"^CTSM_CADS_ETE_[a-zA-Z0-9\-_]+\.(csv|CSV)$",
        RegexOptions.CultureInvariant)]
    public static partial Regex ValidE2EFilenamePattern();
}