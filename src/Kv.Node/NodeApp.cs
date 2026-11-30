using Kv.Node.Api;
using Kv.Node.Hosting;
using Kv.Node.Transport;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.Options;

namespace Kv.Node;

/// <summary>Builds one node's web app: gRPC (HTTP/2) on the Grpc port, the JSON API (HTTP/1.1) on the Http port.</summary>
public static class NodeApp
{
    public static WebApplication Build(string[] args, Action<NodeOptions>? configure = null, Action<ILoggingBuilder>? logging = null)
    {
        var builder = WebApplication.CreateBuilder(args);
        var options = builder.Configuration.GetSection(NodeOptions.Section).Get<NodeOptions>() ?? new NodeOptions();
        configure?.Invoke(options);
        options.Validate();

        logging?.Invoke(builder.Logging);
        builder.Services.AddSingleton(Options.Create(options));

        var self = options.Self;
        var httpUri = new Uri(self.Http);
        var grpcUri = new Uri(self.Grpc);
        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            // Plain-text HTTP/2 needs a dedicated port (no ALPN without TLS), hence two listeners.
            Listen(kestrel, httpUri, HttpProtocols.Http1, options.ListenOnAllInterfaces);
            Listen(kestrel, grpcUri, HttpProtocols.Http2, options.ListenOnAllInterfaces);
            kestrel.Limits.MaxRequestBodySize = 2 * 1024 * 1024;
        });

        builder.Services.AddGrpc(o =>
        {
            o.MaxReceiveMessageSize = GrpcRaftTransport.MaxMessageBytes;
            o.MaxSendMessageSize = GrpcRaftTransport.MaxMessageBytes;
        });
        builder.Services.AddSingleton<GrpcRaftTransport>();
        builder.Services.AddSingleton<IRaftTransport>(sp => sp.GetRequiredService<GrpcRaftTransport>());
        builder.Services.AddSingleton<RaftHost>();
        builder.Services.AddHostedService<RaftHostService>();

        var app = builder.Build();
        app.MapGrpcService<RaftTransportService>();
        app.MapGrpcService<KvGrpcService>();
        app.MapKvHttpApi();
        return app;
    }

    /// <summary>localhost addresses bind to loopback only (local dev, tests); anything else (e.g. node1 in Docker) binds all interfaces.</summary>
    private static void Listen(KestrelServerOptions kestrel, Uri uri, HttpProtocols protocols, bool allInterfaces)
    {
        if (uri.IsLoopback && !allInterfaces) kestrel.ListenLocalhost(uri.Port, o => o.Protocols = protocols);
        else kestrel.ListenAnyIP(uri.Port, o => o.Protocols = protocols);
    }

    /// <summary>Starts the Raft loop with the web host and shuts it down cleanly.</summary>
    private sealed class RaftHostService(RaftHost host, GrpcRaftTransport transport) : IHostedService
    {
        public Task StartAsync(CancellationToken cancellationToken)
        {
            host.Start();
            return Task.CompletedTask;
        }

        public async Task StopAsync(CancellationToken cancellationToken)
        {
            await host.DisposeAsync();
            await transport.DisposeAsync();
        }
    }
}
