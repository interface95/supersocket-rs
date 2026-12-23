using HPSocket;
using HPSocket.Tcp;

namespace FrameworkComparison;

/// <summary>Raw receive events with the framing of the plain socket server.</summary>
internal static class ManualFraming
{
    public static ITcpServer CreateServer()
    {
        var server = new TcpServer();
        server.OnAccept += OnAccept;
        server.OnReceive += OnReceive;
        server.OnClose += OnClose;
        return server;
    }

    private static HandleResult OnAccept(IServer server, IntPtr connectionId, IntPtr client)
    {
        server.SetExtra(connectionId, new UnfinishedLine());
        return HandleResult.Ok;
    }

    /// <summary>HP-Socket raises the events of one connection one after another, so its state needs no lock.</summary>
    private static HandleResult OnReceive(IServer server, IntPtr connectionId, byte[] data)
    {
        var unfinished = server.GetExtra<UnfinishedLine>(connectionId);
        var received = unfinished.Continue(data);

        using var replies = new PooledBufferWriter();
        var consumed = LineFraming.AnswerLines(received, replies);
        unfinished.Keep(received[consumed..]);
        if (received.Length - consumed >= EchoApplication.MaxLineLength)
        {
            return HandleResult.Error;
        }

        if (replies.WrittenCount == 0)
        {
            return HandleResult.Ok;
        }

        // HP-Socket copies the bytes into its own send queue before Send returns.
        return server.Send(connectionId, replies.Buffer, replies.WrittenCount) ? HandleResult.Ok : HandleResult.Error;
    }

    private static HandleResult OnClose(IServer server, IntPtr connectionId, SocketOperation operation, int errorCode)
    {
        server.RemoveExtra(connectionId);
        return HandleResult.Ok;
    }
}
