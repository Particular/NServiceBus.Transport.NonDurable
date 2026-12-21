namespace NServiceBus.Transport.NonDurable.Tests;

using System;
using System.Linq;
using System.Text.RegularExpressions;
using NUnit.Framework;

static partial class PublishWarnings
{
    public static void AssertNoWarnings(string output, params string[] ignoredCoreWarningCodes) =>
        Assert.That(FindWarnings(output, ignoredCoreWarningCodes), Is.Empty, "The publish emitted IL warnings.");

    public static string[] FindWarnings(string output, params string[] ignoredCoreWarningCodes) =>
        [.. Find(output, WarningCode()).Where(line => !IsIgnoredCoreWarning(line, ignoredCoreWarningCodes))];

    public static void AssertNoTransportWarnings(string output) =>
        Assert.That(FindTransportWarnings(output), Is.Empty, "The transport emitted trim or Native AOT warnings.");

    public static string[] FindTransportWarnings(string output) => Find(output, TransportWarning());

    public static string[] FindConsumerWarnings(string output, string[] projectDirectories, params string[] warningCodes)
    {
        var directories = projectDirectories.Select(directory => (
            Path: NormalizePath(directory).TrimEnd('/') + "/",
            Comparison: directory.Contains('\\') ? StringComparison.OrdinalIgnoreCase : StringComparison.Ordinal)).ToArray();
        return [.. Lines(output).Where(line =>
        {
            var file = WarningFilePath().Match(line);
            var warning = WarningCode().Match(line);
            if (!file.Success || !warning.Success || !warningCodes.Contains(warning.Groups["code"].Value, StringComparer.OrdinalIgnoreCase))
            {
                return false;
            }

            var path = NormalizePath(file.Groups["path"].Value);
            return directories.Any(directory => path.StartsWith(directory.Path, directory.Comparison));
        }).Distinct()];
    }

    static bool IsIgnoredCoreWarning(string line, string[] ignoredCoreWarningCodes) =>
        CoreWarning().IsMatch(line) && !TransportWarning().IsMatch(line)
        && ignoredCoreWarningCodes.Contains(WarningCode().Match(line).Groups["code"].Value, StringComparer.OrdinalIgnoreCase);

    static string[] Find(string output, Regex warning) => [.. Lines(output).Where(line => warning.IsMatch(line)).Distinct()];

    static string[] Lines(string output) => output.Split(['\r', '\n'], StringSplitOptions.RemoveEmptyEntries);

    // On macOS the compiler can resolve the /var symlink in a temporary project path.
    static string NormalizePath(string path) =>
        path.StartsWith("/private/var/", StringComparison.Ordinal) ? path["/private".Length..] : path.Replace('\\', '/');

    [GeneratedRegex(@"warning (?<code>IL\d{4}):", RegexOptions.IgnoreCase)]
    private static partial Regex WarningCode();

    [GeneratedRegex(@"^\s*(?<path>.+?)\(\d+(,\d+)*\): ")]
    private static partial Regex WarningFilePath();

    // ILLink can report a Core member without a source location or attribute it to a source package.
    [GeneratedRegex("""
        (?:
            (?:\bNServiceBus\.Core(?:[/\\]|\.dll\b)|fastexpressioncompiler\.internal\.src|particular\.licensing\.sources)
            .*? warning\s IL[23]\d{3}:
          | ^\s* (?:NServiceBus\.|FastExpressionCompiler\.|Particular\.Licensing\.) .*? :\s*
            (?:(?:Trim|AOT)\s analysis\s)? warning\s IL[23]\d{3}:
          | warning\s IL[23]\d{3}: \s* (?:(?:Method|Field|Type)\s+'?)?
            (?:NServiceBus\.|FastExpressionCompiler\.|Particular\.Licensing\.|Assembly\s 'NServiceBus\.Core')
        )
        """, RegexOptions.IgnoreCase | RegexOptions.IgnorePatternWhitespace)]
    private static partial Regex CoreWarning();

    // The transport shares the NServiceBus namespace with Core, so warnings without a source location are matched by its type names.
    // The source path includes src/ because a CI checkout directory can carry the repository name.
    [GeneratedRegex("""
        (?:
            (?:\bsrc[/\\]NServiceBus\.Transport\.NonDurable[/\\]|\bNServiceBus\.Transport\.NonDurable\.dll\b) .*? warning\s IL[23]\d{3}:
          | ^\s* NServiceBus\.(?:NonDurable|InlineExecution|InlineEnvelopeState|BrokerEnvelope|BrokerPayloadStore|PendingEnvelopeEnlistment|ReceivePipelineTransportTransactionMarker|TransportTransactionExtensions)
            .*? :\s* (?:(?:Trim|AOT)\s analysis\s)? warning\s IL[23]\d{3}:
          | warning\s IL[23]\d{3}: \s* (?:(?:Method|Field|Type)\s+'?)?
            (?:NServiceBus\.(?:NonDurable|InlineExecution|InlineEnvelopeState|BrokerEnvelope|BrokerPayloadStore|PendingEnvelopeEnlistment|ReceivePipelineTransportTransactionMarker|TransportTransactionExtensions)|Assembly\s 'NServiceBus\.Transport\.NonDurable')
        )
        """, RegexOptions.IgnoreCase | RegexOptions.IgnorePatternWhitespace)]
    private static partial Regex TransportWarning();
}
