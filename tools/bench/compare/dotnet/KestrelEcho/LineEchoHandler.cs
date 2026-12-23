using System.Buffers;
using System.IO.Pipelines;
using System.Text;
using Microsoft.AspNetCore.Connections;

namespace FrameworkComparison;

/// <summary>Echoes lines over the pipes that Kestrel provides for a raw TCP connection.</summary>
internal sealed class LineEchoHandler : ConnectionHandler
{
    public override async Task OnConnectedAsync(ConnectionContext connection)
    {
        var input = connection.Transport.Input;
        var output = connection.Transport.Output;

        try
        {
            while (true)
            {
                var result = await input.ReadAsync();
                var buffer = result.Buffer;
                var consumed = AnswerLines(buffer, output);
                var unfinished = buffer.Slice(consumed).Length;
                input.AdvanceTo(consumed, buffer.End);

                var flush = await output.FlushAsync();
                if (result.IsCompleted || result.IsCanceled || flush.IsCompleted
                    || unfinished >= EchoApplication.MaxLineLength)
                {
                    return;
                }
            }
        }
        catch (ConnectionResetException)
        {
            // The client reset the connection.
        }
    }

    /// <summary>
    /// Writes the reply to every complete line, so that one flush sends them all, and returns
    /// where the unfinished line starts.
    /// </summary>
    private static SequencePosition AnswerLines(ReadOnlySequence<byte> buffer, PipeWriter output)
    {
        var reader = new SequenceReader<byte>(buffer);
        while (reader.TryReadTo(out ReadOnlySpan<byte> bytes, EchoApplication.LineEnd))
        {
            var line = Encoding.UTF8.GetString(bytes);
            EchoApplication.WriteLine(output, EchoApplication.Handle(line));
        }

        return reader.Position;
    }
}
