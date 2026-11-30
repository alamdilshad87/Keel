// End-to-end load test: N concurrent clients doing linearizable puts/gets for a fixed duration.
//
//   dotnet run -c Release --project bench/Kv.LoadTest                     # starts its own 3-node cluster (fsync on)
//   dotnet run -c Release --project bench/Kv.LoadTest -- --clients 64 --duration 20 --reads 0.9
//   dotnet run -c Release --project bench/Kv.LoadTest -- --endpoints http://localhost:7001,http://localhost:7002
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using Kv.Client;
using Kv.Node;
using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.Logging;

int clients = 32, durationSeconds = 10, valueSize = 100, keySpace = 10_000, nodes = 3;
double readRatio = 0.5;
string? endpointArg = null;
for (int i = 0; i + 1 < args.Length; i += 2)
{
    switch (args[i])
    {
        case "--clients": clients = int.Parse(args[i + 1]); break;
        case "--duration": durationSeconds = int.Parse(args[i + 1]); break;
        case "--reads": readRatio = double.Parse(args[i + 1], System.Globalization.CultureInfo.InvariantCulture); break;
        case "--value-size": valueSize = int.Parse(args[i + 1]); break;
        case "--keys": keySpace = int.Parse(args[i + 1]); break;
        case "--nodes": nodes = int.Parse(args[i + 1]); break;
        case "--endpoints": endpointArg = args[i + 1]; break;
        default: Console.Error.WriteLine($"unknown option {args[i]}"); return 2;
    }
}

var cluster = new List<WebApplication>();
string dataRoot = Path.Combine(Path.GetTempPath(), "keel-loadtest", Guid.NewGuid().ToString("N"));
string[] endpoints;
if (endpointArg is null)
{
    var peers = Enumerable.Range(1, nodes).Select(id => new PeerOptions { Id = id, Grpc = $"http://localhost:{FreePort()}", Http = $"http://localhost:{FreePort()}" }).ToList();
    foreach (var peer in peers)
    {
        var app = NodeApp.Build([], o =>
        {
            o.Id = peer.Id;
            o.DataDir = Path.Combine(dataRoot, $"node{peer.Id}");
            o.Cluster = peers;
            o.TickMs = 50;
        }, logging => logging.SetMinimumLevel(LogLevel.Warning));
        await app.StartAsync();
        cluster.Add(app);
    }
    endpoints = peers.Select(p => p.Grpc).ToArray();
    Console.WriteLine($"Started an in-process {nodes}-node cluster (data in {dataRoot})");
}
else
{
    endpoints = endpointArg.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
}

Console.WriteLine($"{clients} clients, {durationSeconds}s, {readRatio:P0} reads (linearizable), {valueSize}-byte values, {keySpace} keys");
using (var warm = new KvClient(endpoints)) await warm.PutAsync("warm-up", "1"); // wait for a leader

byte[] value = new byte[valueSize];
Random.Shared.NextBytes(value);
var writeLatencies = new List<double>[clients];
var readLatencies = new List<double>[clients];
long errors = 0;
using var stop = new CancellationTokenSource(TimeSpan.FromSeconds(durationSeconds));
var started = Stopwatch.StartNew();

await Task.WhenAll(Enumerable.Range(0, clients).Select(async c =>
{
    writeLatencies[c] = [];
    readLatencies[c] = [];
    var rng = new Random(c);
    using var client = new KvClient(endpoints);
    while (!stop.IsCancellationRequested)
    {
        byte[] key = System.Text.Encoding.UTF8.GetBytes($"key-{rng.Next(keySpace):D6}");
        bool read = rng.NextDouble() < readRatio;
        long t0 = Stopwatch.GetTimestamp();
        try
        {
            if (read) await client.GetAsync(key);
            else await client.PutAsync(key, value);
            (read ? readLatencies : writeLatencies)[c].Add(Stopwatch.GetElapsedTime(t0).TotalMilliseconds);
        }
        catch (Exception) when (!stop.IsCancellationRequested)
        {
            Interlocked.Increment(ref errors);
        }
        catch (Exception)
        {
            break;
        }
    }
}));
double elapsed = started.Elapsed.TotalSeconds;

var writes = writeLatencies.SelectMany(l => l).Order().ToArray();
var reads = readLatencies.SelectMany(l => l).Order().ToArray();
Console.WriteLine();
Console.WriteLine($"| {"op",-6} | {"ops/s",9} | {"p50 ms",7} | {"p95 ms",7} | {"p99 ms",7} | {"max ms",7} |");
Console.WriteLine("|--------|-----------|---------|---------|---------|---------|");
Row("put", writes);
Row("get", reads);
Row("total", writes.Concat(reads).Order().ToArray());
Console.WriteLine($"\nerrors: {errors}");

foreach (var app in cluster)
{
    await app.StopAsync();
    await app.DisposeAsync();
}
try { Directory.Delete(dataRoot, recursive: true); } catch (IOException) { }
return 0;

void Row(string name, double[] sorted)
{
    if (sorted.Length == 0) return;
    double P(double q) => sorted[Math.Min(sorted.Length - 1, (int)(q * sorted.Length))];
    Console.WriteLine($"| {name,-6} | {sorted.Length / elapsed,9:N0} | {P(0.50),7:F2} | {P(0.95),7:F2} | {P(0.99),7:F2} | {sorted[^1],7:F2} |");
}

static int FreePort()
{
    using var listener = new TcpListener(IPAddress.Loopback, 0);
    listener.Start();
    return ((IPEndPoint)listener.LocalEndpoint).Port;
}
