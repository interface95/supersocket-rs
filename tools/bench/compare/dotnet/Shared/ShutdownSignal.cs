using System.Runtime.InteropServices;

namespace FrameworkComparison;

/// <summary>SIGINT and SIGTERM as a token, for the servers that run without a .NET host.</summary>
internal sealed class ShutdownSignal : IDisposable
{
    private readonly CancellationTokenSource _stopping = new();
    private readonly PosixSignalRegistration _interrupt;
    private readonly PosixSignalRegistration _terminate;

    public ShutdownSignal()
    {
        _interrupt = PosixSignalRegistration.Create(PosixSignal.SIGINT, OnSignal);
        _terminate = PosixSignalRegistration.Create(PosixSignal.SIGTERM, OnSignal);
    }

    public CancellationToken Token => _stopping.Token;

    public void Wait() => Token.WaitHandle.WaitOne();

    public void Dispose()
    {
        _interrupt.Dispose();
        _terminate.Dispose();
    }

    private void OnSignal(PosixSignalContext context)
    {
        // The default action would end the process before the server has stopped.
        context.Cancel = true;
        _stopping.Cancel();
    }
}
