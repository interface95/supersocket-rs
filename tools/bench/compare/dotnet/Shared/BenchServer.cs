using System.Globalization;
using System.Runtime;
using System.Runtime.InteropServices;

namespace FrameworkComparison;

/// <summary>What the benchmark runner expects from every server process.</summary>
internal static class BenchServer
{
    public const int Backlog = 1024;

    public static int ReadPort() => ReadInteger("BENCH_PORT", 4040, ushort.MaxValue);

    public static int ReadInteger(string name, int fallback, int maximum)
    {
        var value = Environment.GetEnvironmentVariable(name);
        if (string.IsNullOrEmpty(value))
        {
            return fallback;
        }

        if (!int.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out var parsed)
            || parsed < 1 || parsed > maximum)
        {
            throw new ArgumentException($"{name} must be an integer in 1..{maximum}.");
        }

        return parsed;
    }

    /// <summary>Tells the runner that clients can connect, and which runtime settings took effect.</summary>
    public static void AnnounceListening(int port) => Console.WriteLine(
        $"LISTENING 127.0.0.1:{port} framework={RuntimeInformation.FrameworkDescription} " +
        $"server_gc={GCSettings.IsServerGC} processors={Environment.ProcessorCount}");
}
