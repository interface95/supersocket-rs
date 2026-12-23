using FrameworkComparison;
using HPSocket;

var port = BenchServer.ReadPort();
var workers = BenchServer.ReadInteger("BENCH_HP_WORKERS", 2 * Environment.ProcessorCount + 2, 512);
var framing = Environment.GetEnvironmentVariable("BENCH_HP_FRAMING");
using var shutdown = new ShutdownSignal();
using ITcpServer server = framing switch
{
    null or "" or "manual" => ManualFraming.CreateServer(),
    "adapter" => AdapterFraming.CreateServer(),
    _ => throw new ArgumentException("BENCH_HP_FRAMING must be manual or adapter.")
};

server.Address = "127.0.0.1";
server.Port = (ushort)port;
server.NoDelay = true;

// HP-Socket counts every CPU of the machine, even those outside the affinity mask of the process.
server.WorkerThreadCount = (uint)workers;

// Each worker accepts from a listening socket of its own, so this is the backlog per worker.
server.SocketListenQueue = BenchServer.Backlog;

// The default of 10,000 leaves no room above the largest benchmark run.
server.MaxConnectionCount = 100_000;

if (!server.Start())
{
    throw new InvalidOperationException($"HP-Socket did not start: {server.ErrorCode}, {server.ErrorMessage}");
}

BenchServer.AnnounceListening(port);
shutdown.Wait();

// Dispose releases state that a callback may still use, so the workers have to be gone by then.
server.Stop();
