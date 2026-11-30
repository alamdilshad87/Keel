using System.Text;
using Google.Protobuf;
using Grpc.Core;
using Grpc.Net.Client;
using Kv.Client.Protos;

namespace Kv.Client;

public sealed class KvClientOptions
{
    /// <summary>Total time an operation may take, across all retries.</summary>
    public TimeSpan Timeout { get; init; } = TimeSpan.FromSeconds(15);

    public TimeSpan AttemptTimeout { get; init; } = TimeSpan.FromSeconds(6);

    /// <summary>Identifies this client's write session; 0 picks a random id.</summary>
    public long ClientId { get; init; }
}

/// <summary>
/// Talks to any node, follows <c>NotLeader</c> hints to the leader, and retries through elections and
/// node failures. Every write carries (client id, seq), so a retry of a write whose reply was lost is
/// applied at most once by the cluster. Safe for concurrent use.
/// </summary>
public sealed class KvClient : IDisposable
{
    private readonly string[] _endpoints;
    private readonly KvClientOptions _options;
    private readonly Dictionary<string, GrpcChannel> _channels = [];
    private readonly SortedSet<long> _inFlight = [];
    private readonly object _lock = new();
    private string? _leader;
    private int _next;
    private long _seq;

    public long ClientId { get; }

    public KvClient(IEnumerable<string> endpoints, KvClientOptions? options = null)
    {
        _endpoints = endpoints.Select(e => e.TrimEnd('/')).Where(e => e.Length > 0).Distinct().ToArray();
        if (_endpoints.Length == 0) throw new ArgumentException("At least one endpoint is required.", nameof(endpoints));
        _options = options ?? new KvClientOptions();
        ClientId = _options.ClientId != 0 ? _options.ClientId : Random.Shared.NextInt64(1, long.MaxValue);
    }

    /// <summary>The endpoint the last successful call went to (the leader, for writes and linearizable reads).</summary>
    public string? CurrentLeader => _leader;

    public Task<long> PutAsync(string key, string value, CancellationToken ct = default) =>
        PutAsync(Encoding.UTF8.GetBytes(key), Encoding.UTF8.GetBytes(value), ct);

    public async Task<long> PutAsync(byte[] key, byte[] value, CancellationToken ct = default)
    {
        long seq = BeginWrite(out long acked);
        try
        {
            var request = new PutRequest
            {
                Key = ByteString.CopyFrom(key), Value = ByteString.CopyFrom(value),
                ClientId = ClientId, Seq = seq, AckedSeq = acked,
            };
            var reply = await Invoke((c, o) => c.PutAsync(request, o).ResponseAsync,
                r => r.ResultCase == WriteReply.ResultOneofCase.NotLeader ? r.NotLeader : null, ct);
            return reply.Index;
        }
        finally
        {
            EndWrite(seq);
        }
    }

    public Task<long> DeleteAsync(string key, CancellationToken ct = default) => DeleteAsync(Encoding.UTF8.GetBytes(key), ct);

    public async Task<long> DeleteAsync(byte[] key, CancellationToken ct = default)
    {
        long seq = BeginWrite(out long acked);
        try
        {
            var request = new DeleteRequest { Key = ByteString.CopyFrom(key), ClientId = ClientId, Seq = seq, AckedSeq = acked };
            var reply = await Invoke((c, o) => c.DeleteAsync(request, o).ResponseAsync,
                r => r.ResultCase == WriteReply.ResultOneofCase.NotLeader ? r.NotLeader : null, ct);
            return reply.Index;
        }
        finally
        {
            EndWrite(seq);
        }
    }

    public async Task<string?> GetAsync(string key, bool stale = false, CancellationToken ct = default)
    {
        var value = await GetAsync(Encoding.UTF8.GetBytes(key), stale, ct);
        return value is null ? null : Encoding.UTF8.GetString(value);
    }

    /// <summary>Linearizable by default (served by the leader through ReadIndex); <paramref name="stale"/> reads any node's local copy.</summary>
    public async Task<byte[]?> GetAsync(byte[] key, bool stale = false, CancellationToken ct = default)
    {
        var request = new GetRequest { Key = ByteString.CopyFrom(key), Stale = stale };
        var reply = await Invoke((c, o) => c.GetAsync(request, o).ResponseAsync,
            r => r.ResultCase == GetReply.ResultOneofCase.NotLeader ? r.NotLeader : null, ct);
        return reply.Value.Found ? reply.Value.Data.ToByteArray() : null;
    }

    public async Task<StatusReply> StatusAsync(string endpoint, CancellationToken ct = default)
    {
        var client = new KvService.KvServiceClient(Channel(endpoint.TrimEnd('/')));
        return await client.StatusAsync(new StatusRequest(), deadline: DateTime.UtcNow.Add(_options.AttemptTimeout), cancellationToken: ct);
    }

    public IReadOnlyList<string> Endpoints => _endpoints;

    // ---------------------------------------------------------------- retry loop

    private async Task<T> Invoke<T>(
        Func<KvService.KvServiceClient, CallOptions, Task<T>> call,
        Func<T, NotLeader?> notLeader,
        CancellationToken ct)
    {
        var deadline = DateTime.UtcNow + _options.Timeout;
        int attempt = 0;
        Exception? last = null;
        while (DateTime.UtcNow < deadline)
        {
            ct.ThrowIfCancellationRequested();
            string endpoint = _leader ?? NextEndpoint();
            var attemptDeadline = Min(deadline, DateTime.UtcNow + _options.AttemptTimeout);
            try
            {
                var reply = await call(new KvService.KvServiceClient(Channel(endpoint)), new CallOptions(deadline: attemptDeadline, cancellationToken: ct));
                var redirect = notLeader(reply);
                if (redirect is null)
                {
                    _leader = endpoint;
                    return reply;
                }
                if (redirect.LeaderGrpc.Length > 0 && redirect.LeaderGrpc.TrimEnd('/') != endpoint)
                {
                    _leader = redirect.LeaderGrpc.TrimEnd('/'); // go straight to the leader, no back-off
                    continue;
                }
                _leader = null; // election in progress
                last = new InvalidOperationException("No leader available.");
            }
            catch (RpcException ex) when (ex.StatusCode is StatusCode.Unavailable or StatusCode.DeadlineExceeded or StatusCode.Internal or StatusCode.Unknown or StatusCode.Cancelled
                                          && !ct.IsCancellationRequested)
            {
                _leader = null; // node down or slow: try another one
                last = ex;
            }
            catch (HttpRequestException ex)
            {
                _leader = null;
                last = ex;
            }
            await Task.Delay(TimeSpan.FromMilliseconds(Math.Min(25 * (1 << Math.Min(attempt++, 5)), 500)), ct);
        }
        throw new TimeoutException($"Operation did not complete within {_options.Timeout.TotalSeconds:0}s.", last);
    }

    private string NextEndpoint()
    {
        lock (_lock) return _endpoints[_next++ % _endpoints.Length];
    }

    private GrpcChannel Channel(string endpoint)
    {
        lock (_lock)
        {
            if (!_channels.TryGetValue(endpoint, out var channel))
            {
                channel = GrpcChannel.ForAddress(endpoint, new GrpcChannelOptions { MaxReceiveMessageSize = 8 * 1024 * 1024 });
                _channels[endpoint] = channel;
            }
            return channel;
        }
    }

    /// <summary>Allocates a sequence number; acked = highest seq below every write still in flight.</summary>
    private long BeginWrite(out long acked)
    {
        lock (_lock)
        {
            long seq = ++_seq;
            _inFlight.Add(seq);
            acked = _inFlight.Min - 1;
            return seq;
        }
    }

    private void EndWrite(long seq)
    {
        lock (_lock) _inFlight.Remove(seq);
    }

    private static DateTime Min(DateTime a, DateTime b) => a < b ? a : b;

    public void Dispose()
    {
        lock (_lock)
        {
            foreach (var channel in _channels.Values) channel.Dispose();
            _channels.Clear();
        }
    }
}
