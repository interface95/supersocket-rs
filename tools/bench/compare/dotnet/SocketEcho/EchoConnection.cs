using System.Net.Sockets;

namespace FrameworkComparison;

/// <summary>The receive, answer and send loop of one client.</summary>
internal static class EchoConnection
{
    private const int InitialBufferSize = 4096;

    public static async Task ServeAsync(Socket socket)
    {
        var buffer = new byte[InitialBufferSize];
        var buffered = 0;

        try
        {
            socket.NoDelay = true;
            while (true)
            {
                var count = await socket.ReceiveAsync(buffer.AsMemory(buffered));
                if (count == 0)
                {
                    return;
                }

                buffered += count;
                using var replies = new PooledBufferWriter();
                var consumed = LineFraming.AnswerLines(buffer.AsSpan(0, buffered), replies);

                // The next read continues the line that is still incomplete.
                buffered -= consumed;
                buffer.AsSpan(consumed, buffered).CopyTo(buffer);
                if (buffered >= EchoApplication.MaxLineLength)
                {
                    return;
                }

                if (buffered == buffer.Length)
                {
                    Array.Resize(ref buffer, buffer.Length * 2);
                }

                var unsent = replies.WrittenMemory;
                while (unsent.Length > 0)
                {
                    var sent = await socket.SendAsync(unsent);
                    unsent = unsent[sent..];
                }
            }
        }
        catch (SocketException)
        {
            // The client reset the connection.
        }
        finally
        {
            socket.Dispose();
        }
    }
}
