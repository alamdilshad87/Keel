using Microsoft.AspNetCore.Builder;
using System.Net;
using System.Net.Sockets;
using Kv.Client;
using Kv.Node.Hosting;
using Kv.Raft;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Kv.Node.Tests;

/// <summary>Runs real nodes (Kestrel + gRPC + on-disk storage) in this process on free localhost ports.</summary>
internal sealed class NodeCluster : IAsyncDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "keel-node-tests", Guid.NewGuid().ToString("N"));
    private readonly Dictionary<int, WebApplication> _running = [];
    private readonly Action<NodeOptions>? _tweak;

    public List<PeerOptions> Peers { get; }

    public int[] Ids => Peers.Select(p => p.Id).ToArray();

    public NodeCluster(int size, Action<NodeOptions>? tweak = null)
    {
        _tweak = tweak;
        Peers = Enumerable.Range(1, size).Select(id => new PeerOptions
        {
            Id = id,
            Grpc = $"http://localhost:{FreePort()}",
            Http = $"http://localhost:{FreePort()}",
        }).ToList();
    }

    public static async Task<NodeCluster> StartAsync(int size, Action<NodeOptions>? tweak = null)
    {
        var cluster = new NodeCluster(size, tweak);
        foreach (int id in cluster.Ids) await cluster.StartNodeAsync(id);
        return cluster;
    }

    public async Task StartNodeAsync(int id)
    {
        var app = NodeApp.Build([], o =>
        {
            o.Id = id;
            o.DataDir = Path.Combine(_root, $"node{id}");
            o.Cluster = Peers.Select(p => new PeerOptions { Id = p.Id, Grpc = p.Grpc, Http = p.Http }).ToList();
            // 500–1000 ms election timeout: fast enough for tests, tolerant of CPU starvation on busy CI runners.
            o.TickMs = 25;
            o.ElectionTicks = 20;
            o.HeartbeatTicks = 2;
            o.RequestTimeoutMs = 3_000;
            _tweak?.Invoke(o);
        }, logging => logging.SetMinimumLevel(LogLevel.Warning));
        await app.StartAsync();
        _running[id] = app;
    }

    public async Task StopNodeAsync(int id)
    {
        if (!_running.Remove(id, out var app)) return;
        await app.StopAsync();
        await app.DisposeAsync();
    }

    public bool IsRunning(int id) => _running.ContainsKey(id);

    public RaftHost Host(int id) => _running[id].Services.GetRequiredService<RaftHost>();

    public NodeStatus Status(int id) => Host(id).Status;

    /// <summary>Waits until a majority of running nodes agree on a live leader in the same term.</summary>
    public async Task<int> WaitForLeaderAsync(TimeSpan? timeout = null)
    {
        var deadline = DateTime.UtcNow + (timeout ?? TimeSpan.FromSeconds(15));
        while (DateTime.UtcNow < deadline)
        {
            var statuses = _running.Keys.Select(id => Status(id).Raft).ToList();
            var leader = statuses.Where(s => s.Role == Role.Leader).OrderByDescending(s => s.Term).FirstOrDefault();
            if (leader is not null && statuses.Count(s => s.LeaderId == leader.Id && s.Term == leader.Term) > Peers.Count / 2)
                return leader.Id;
            await Task.Delay(20);
        }
        throw new TimeoutException("no leader elected");
    }

    public async Task WaitUntilAsync(Func<bool> condition, string what, TimeSpan? timeout = null)
    {
        var deadline = DateTime.UtcNow + (timeout ?? TimeSpan.FromSeconds(15));
        while (!condition())
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException($"timed out waiting for {what}");
            await Task.Delay(20);
        }
    }

    public KvClient Client(params int[] order)
    {
        var peers = order.Length == 0 ? Peers : order.Select(id => Peers.Single(p => p.Id == id)).ToList();
        return new KvClient(peers.Select(p => p.Grpc), new KvClientOptions { Timeout = TimeSpan.FromSeconds(20), AttemptTimeout = TimeSpan.FromSeconds(4) });
    }

    public HttpClient Http(int id, bool followRedirects = false) =>
        new(new HttpClientHandler { AllowAutoRedirect = followRedirects }) { BaseAddress = new Uri(Peers.Single(p => p.Id == id).Http) };

    public string DataDir(int id) => Path.Combine(_root, $"node{id}");

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    public async ValueTask DisposeAsync()
    {
        foreach (int id in _running.Keys.ToList()) await StopNodeAsync(id);
        for (int attempt = 0; attempt < 5; attempt++)
        {
            try
            {
                if (Directory.Exists(_root)) Directory.Delete(_root, recursive: true);
                return;
            }
            catch (IOException) { await Task.Delay(100); }
            catch (UnauthorizedAccessException) { await Task.Delay(100); }
        }
    }
}
