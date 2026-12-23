using System.Net;
using FrameworkComparison;
using Microsoft.AspNetCore.Connections;

var port = BenchServer.ReadPort();

// The host watches its content root with all subdirectories. The default is the working directory,
// whose size would then show up in the startup time and the memory of this process.
var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions
{
    Args = args,
    ContentRootPath = AppContext.BaseDirectory
});
builder.Logging.ClearProviders();
builder.WebHost.UseSockets(options =>
{
    options.NoDelay = true;
    options.Backlog = BenchServer.Backlog;
});
builder.WebHost.ConfigureKestrel(options =>
    options.Listen(IPAddress.Loopback, port, listen => listen.UseConnectionHandler<LineEchoHandler>()));

// Kestrel aborts the connections that are still open after this time; the default is 30 seconds.
builder.Services.Configure<HostOptions>(options => options.ShutdownTimeout = TimeSpan.FromSeconds(1));

await using var app = builder.Build();
await app.StartAsync();
BenchServer.AnnounceListening(port);
await app.WaitForShutdownAsync();
