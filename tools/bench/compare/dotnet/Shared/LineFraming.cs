using System.Buffers;
using System.Text;

namespace FrameworkComparison;

/// <summary>Hand-written framing for the servers that only get raw bytes from their socket library.</summary>
internal static class LineFraming
{
    /// <summary>Answers every complete line and returns how many bytes those lines took.</summary>
    public static int AnswerLines(ReadOnlySpan<byte> received, IBufferWriter<byte> replies)
    {
        var consumed = 0;
        while (true)
        {
            var length = received[consumed..].IndexOf(EchoApplication.LineEnd);
            if (length < 0)
            {
                return consumed;
            }

            var line = Encoding.UTF8.GetString(received.Slice(consumed, length));
            EchoApplication.WriteLine(replies, EchoApplication.Handle(line));
            consumed += length + EchoApplication.LineEnd.Length;
        }
    }
}
