using System.Threading.Channels;
using Kv.Node.Storage;
using Kv.Node.Transport;
using Kv.Raft;
using Kv.Raft.Server;
using Kv.Raft.StateMachine;
using Microsoft.Extensions.Options;

namespace Kv.Node.Hosting;

public sealed record NodeStatus(RaftStatus Raft, long SnapshotsTaken, long SnapshotsInstalled, int Keys);

/// <summary>
/// Runs a <see cref="RaftServer"/> on a single event-loop task. Ticks, peer messages and client
/// requests are queued into a channel; after draining whatever is queued the loop processes the
/// Ready once, so one fsync covers the whole drained batch (group commit). Nothing else touches the
/// server, so it needs no locks. All Raft/KV logic lives in RaftServer, which the deterministic
/// simulator drives too; this class is only threads, timers and sockets.
/// </summary>
public sealed class RaftHost : IAsyncDisposable
{
    private abstract record Event;
    private sealed record TickEvent : Event { public static readonly TickEvent Instance = new(); }
    private sealed record MessageEvent(RaftMessage Message) : Event;
    private sealed record WriteEvent(KvCommand Command, TaskCompletionSource<WriteOutcome> Done) : Event;
    private sealed record ReadEvent(byte[] Key, TaskCompletionSource<ReadOutcome> Done) : Event;

    private readonly NodeOptions _options;
    private readonly ILogger<RaftHost> _logger;
    private readonly RaftStorage _storage;
    private readonly LsmKvStateMachine _stateMachine;
    private readonly RaftServer _server;
    private readonly Channel<Event> _events = Channel.CreateUnbounded<Event>(new UnboundedChannelOptions { SingleReader = true });
    private readonly CancellationTokenSource _stop = new();
    private Task? _loop;
    private Task? _ticker;
    private volatile NodeStatus _status;
    private int _disposed;

    public RaftHost(IOptions<NodeOptions> options, IRaftTransport transport, ILogger<RaftHost> logger)
    {
        _options = options.Value;
        _options.Validate();
        _logger = logger;

        string dir = Path.GetFullPath(_options.DataDir);
        _storage = new RaftStorage(Path.Combine(dir, "raft"));
        _stateMachine = new LsmKvStateMachine(Path.Combine(dir, "state"));
        _server = new RaftServer(
            new RaftConfig
            {
                Id = _options.Id,
                Members = _options.Cluster.Select(p => p.Id).ToList(),
                ElectionTicks = _options.ElectionTicks,
                HeartbeatTicks = _options.HeartbeatTicks,
                SnapshotChunkBytes = _options.SnapshotChunkBytes,
                RandomSeed = Environment.TickCount ^ _options.Id,
            },
            _storage,
            _stateMachine,
            transport.Send,
            _options.SnapshotThreshold,
            message => _logger.LogInformation("Node {Id}: {Message}", _options.Id, message));

        _status = BuildStatus();
        _logger.LogInformation("Node {Id} starting: term {Term}, log {First}..{Last}, applied {Applied}",
            _options.Id, _server.Node.Term, _storage.FirstIndex, _storage.LastIndex, _stateMachine.AppliedIndex);
    }

    public NodeStatus Status => _status;

    public int Id => _options.Id;

    public void Start()
    {
        _loop = Task.Factory.StartNew(RunLoop, TaskCreationOptions.LongRunning).Unwrap();
        _ticker = Task.Run(RunTicker);
    }

    // ---------------------------------------------------------------- public API (any thread)

    public void Deliver(RaftMessage message) => _events.Writer.TryWrite(new MessageEvent(message));

    public async Task<WriteOutcome> WriteAsync(KvCommand command, CancellationToken ct)
    {
        var done = new TaskCompletionSource<WriteOutcome>(TaskCreationOptions.RunContinuationsAsynchronously);
        _events.Writer.TryWrite(new WriteEvent(command, done));
        return await done.Task.WaitAsync(ct).ConfigureAwait(false);
    }

    /// <summary>Linearizable read through ReadIndex (only on the leader).</summary>
    public async Task<ReadOutcome> ReadAsync(byte[] key, CancellationToken ct)
    {
        var done = new TaskCompletionSource<ReadOutcome>(TaskCreationOptions.RunContinuationsAsynchronously);
        _events.Writer.TryWrite(new ReadEvent(key, done));
        return await done.Task.WaitAsync(ct).ConfigureAwait(false);
    }

    /// <summary>Possibly-stale read of this node's local state (any node, any thread: the LSM store is thread-safe).</summary>
    public byte[]? ReadLocal(byte[] key) => _stateMachine.Get(key);

    // ---------------------------------------------------------------- the loop

    private async Task RunTicker()
    {
        using var timer = new PeriodicTimer(TimeSpan.FromMilliseconds(_options.TickMs));
        try
        {
            while (await timer.WaitForNextTickAsync(_stop.Token).ConfigureAwait(false))
                _events.Writer.TryWrite(TickEvent.Instance);
        }
        catch (OperationCanceledException)
        {
        }
    }

    private async Task RunLoop()
    {
        var reader = _events.Reader;
        try
        {
            ProcessReady(); // a restarted node may already know of committed-but-unapplied entries
            while (await reader.WaitToReadAsync(_stop.Token).ConfigureAwait(false))
            {
                int handled = 0;
                while (handled++ < 4_096 && reader.TryRead(out var ev)) Handle(ev);
                ProcessReady();
            }
        }
        catch (OperationCanceledException) when (_stop.IsCancellationRequested)
        {
        }
        catch (Exception ex)
        {
            // Storage failures are not survivable: stop participating rather than act on state that isn't durable.
            _logger.LogCritical(ex, "Raft loop crashed; node {Id} stops participating", _options.Id);
            throw;
        }
    }

    private void Handle(Event ev)
    {
        switch (ev)
        {
            case TickEvent:
                _server.Tick();
                break;
            case MessageEvent m:
                _server.Receive(m.Message);
                break;
            case WriteEvent w:
                _server.Write(w.Command, outcome => w.Done.TrySetResult(outcome));
                break;
            case ReadEvent r:
                _server.Read(r.Key, outcome => r.Done.TrySetResult(outcome));
                break;
        }
    }

    private void ProcessReady()
    {
        _server.ProcessReady();
        _status = BuildStatus();
    }

    private NodeStatus BuildStatus() =>
        new(_server.Node.GetStatus(), _server.SnapshotsTaken, _server.SnapshotsInstalled, _stateMachine.ApproximateKeyCount);

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0) return; // hosted-service stop and DI disposal both call this
        _stop.Cancel();
        _events.Writer.TryComplete();
        try
        {
            if (_loop is not null) await _loop.ConfigureAwait(false);
            if (_ticker is not null) await _ticker.ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Raft loop ended with an error");
        }
        _server.FailAllPending();
        _storage.Dispose();
        _stateMachine.Dispose();
        _stop.Dispose();
    }
}
