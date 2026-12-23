using System.Buffers;
using System.Text;

namespace FrameworkComparison;

/// <summary>The application all servers run: every CRLF line is answered with the same line.</summary>
internal static class EchoApplication
{
    /// <summary>
    /// Where the framing is ours, a client that never ends its line is disconnected here.
    /// SuperSocket has the same limit by default.
    /// </summary>
    public const int MaxLineLength = 1024 * 1024;

    public static ReadOnlySpan<byte> LineEnd => "\r\n"u8;

    /// <summary>
    /// Turns a request into its reply. It takes and returns text because decoding and encoding a
    /// string per line is part of the measured work.
    /// </summary>
    public static string Handle(string line) => line;

    /// <summary>Encodes a reply and returns its size in bytes.</summary>
    public static int WriteLine(IBufferWriter<byte> output, string line)
    {
        var length = (int)Encoding.UTF8.GetBytes(line, output);
        output.Write(LineEnd);
        return length + LineEnd.Length;
    }
}
