using System.Text;
using HPSocket;
using HPSocket.Adapter;
using HPSocket.Tcp;

namespace FrameworkComparison;

/// <summary>The framing that HPSocket.Net ships: an adapter cuts the lines and hands them over one by one.</summary>
internal static class AdapterFraming
{
    public static ITcpServer CreateServer()
    {
        var server = new TcpServer<string>
        {
            DataReceiveAdapter = new LineReceiveAdapter()
        };
        server.OnParseRequestBody += OnLine;
        return server;
    }

    private static HandleResult OnLine(ITcpServer server, IntPtr connectionId, string line)
    {
        using var reply = new PooledBufferWriter();
        EchoApplication.WriteLine(reply, EchoApplication.Handle(line));

        // HP-Socket copies the bytes into its own send queue before Send returns.
        return server.Send(connectionId, reply.Buffer, reply.WrittenCount) ? HandleResult.Ok : HandleResult.Error;
    }

    private sealed class LineReceiveAdapter()
        : TerminatorDataReceiveAdapter<string>(EchoApplication.LineEnd.ToArray())
    {
        public override string ParseRequestBody(byte[] data) => Encoding.UTF8.GetString(data);
    }
}
