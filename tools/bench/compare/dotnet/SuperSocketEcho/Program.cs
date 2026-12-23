using FrameworkComparison;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using SuperSocket.ProtoBase;
using SuperSocket.Server;
using SuperSocket.Server.Abstractions;
using SuperSocket.Server.Host;

var port = BenchServer.ReadPort();
var encoder = new LineEncoder();
using var host = SuperSocketHostBuilder.Create<TextPackageInfo, LinePipelineFilter>(args)
    .UsePackageHandler((session, package) =>
        session.SendAsync(encoder, EchoApplication.Handle(package.Text)))
    .ConfigureSuperSocket(options =>
    {
        options.Name = "line-echo";
        options.Listeners =
        [
            new ListenOptions
            {
                Ip = "127.0.0.1",
                Port = port,
                BackLog = BenchServer.Backlog,
                NoDelay = true
            }
        ];
    })
    .ConfigureLogging((_, logging) => logging.ClearProviders())

    // The host watches its content root with all subdirectories. The default is the working directory,
    // whose size would then show up in the startup time and the memory of this process.
    .UseContentRoot(AppContext.BaseDirectory)
    .Build();

await host.StartAsync();
BenchServer.AnnounceListening(port);
await host.WaitForShutdownAsync();
