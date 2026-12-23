using System.Net;
using System.Net.Sockets;
using FrameworkComparison;

var port = BenchServer.ReadPort();
using var shutdown = new ShutdownSignal();
using var listener = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
listener.Bind(new IPEndPoint(IPAddress.Loopback, port));
listener.Listen(BenchServer.Backlog);
BenchServer.AnnounceListening(port);

while (true)
{
    try
    {
        var socket = await listener.AcceptAsync(shutdown.Token);

        // On the thread pool, because a client that always has data ready would otherwise keep
        // this loop from accepting the next one.
        _ = Task.Run(() => EchoConnection.ServeAsync(socket));
    }
    catch (SocketException)
    {
        // The client gave up while it was waiting in the backlog.
    }
    catch (OperationCanceledException)
    {
        // Leaving Main ends the process, and with it the connections that are still open.
        return;
    }
}
