using System.Threading.Channels;
using Grpc.Core;
using Grpc.Net.Client;
using Kv.Node.Protos;
using Kv.Raft;
using Microsoft.Extensions.Options;

namespace Kv.Node.Transport;

/// <summary>Sends Raft messages to peers. Fire-and-forget: Raft already tolerates loss, so failures are dropped.</summary>
public interface IRaftTransport
{
    void Send(IReadOnlyList<RaftMessage> messages);
}

/// <summary>
/// One outbound queue and sender loop per peer. Messages are batched into a single unary gRPC call;
/// if the peer is down the batch is dropped and the loop backs off briefly. Raft's own retries
/// (heartbeats, probes) redo the work once the peer is back.
/// </summary>
internal sealed class GrpcRaftTransport : IRaftTransport, IAsyncDisposable
{
    public const int MaxMessageBytes = 32 * 1024 * 1024;
    private const int MaxBatchBytes = 4 * 1024 * 1024;

    private sealed class Peer
    {
        public required int Id { get; init; }
        public required GrpcChannel Channel { get; init; }
        public required RaftTransport.RaftTransportClient Client { get; init; }
        public Channel<RaftMessage> Queue { get; } = System.Threading.Channels.Channel.CreateBounded<RaftMessage>(
            new BoundedChannelOptions(10_000) { FullMode = BoundedChannelFullMode.DropWrite, SingleReader = true });
        public Task? Loop { get; set; }
    }

    private readonly Dictionary<int, Peer> _peers = [];
    private readonly CancellationTokenSource _stop = new();
    private readonly ILogger<GrpcRaftTransport> _logger;

    public GrpcRaftTransport(IOptions<NodeOptions> options, ILogger<GrpcRaftTransport> logger)
    {
        _logger = logger;
        var node = options.Value;
        foreach (var peer in node.Cluster.Where(p => p.Id != node.Id))
        {
            var channel = GrpcChannel.ForAddress(peer.Grpc, new GrpcChannelOptions
            {
                MaxSendMessageSize = MaxMessageBytes,
                MaxReceiveMessageSize = MaxMessageBytes,
            });
            var p = new Peer { Id = peer.Id, Channel = channel, Client = new RaftTransport.RaftTransportClient(channel) };
            p.Loop = Task.Run(() => SendLoop(p));
            _peers[peer.Id] = p;
        }
    }

    public void Send(IReadOnlyList<RaftMessage> messages)
    {
        foreach (var m in messages)
        {
            if (_peers.TryGetValue(m.To, out var peer)) peer.Queue.Writer.TryWrite(m);
        }
    }

    private async Task SendLoop(Peer peer)
    {
        var ct = _stop.Token;
        var reader = peer.Queue.Reader;
        int failures = 0;
        try
        {
            while (await reader.WaitToReadAsync(ct).ConfigureAwait(false))
            {
                var batch = new MessageBatch();
                int bytes = 0;
                while (bytes < MaxBatchBytes && reader.TryRead(out var m))
                {
                    batch.Messages.Add(ProtoMapper.ToProto(m));
                    bytes += ProtoMapper.ApproximateSize(m);
                }

                try
                {
                    await peer.Client.DeliverAsync(batch, deadline: DateTime.UtcNow.AddSeconds(5), cancellationToken: ct).ConfigureAwait(false);
                    failures = 0;
                }
                catch (RpcException ex) when (!ct.IsCancellationRequested)
                {
                    // Peer unreachable: drop this batch. Drain what piled up meanwhile, too: it is stale.
                    if (failures++ == 0) _logger.LogDebug("Peer {Peer} unreachable: {Status}", peer.Id, ex.StatusCode);
                    await Task.Delay(Math.Min(50 * failures, 500), ct).ConfigureAwait(false);
                    while (reader.TryRead(out _)) { }
                }
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
        }
        catch (RpcException) when (ct.IsCancellationRequested)
        {
        }
    }

    private int _disposed;

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
        _stop.Cancel();
        foreach (var p in _peers.Values)
        {
            p.Queue.Writer.TryComplete();
            if (p.Loop is not null) await p.Loop.ConfigureAwait(false);
            p.Channel.Dispose();
        }
        _stop.Dispose();
    }
}
