using System.Text;
using Kv.Raft.Server;
using Kv.Raft.StateMachine;

namespace Kv.Simulator;

public sealed record SimClientOptions
{
    public int Keys { get; init; } = 3;
    public int AttemptTimeoutMs { get; init; } = 300;
    public int OperationTimeoutMs { get; init; } = 2_000;
    public int MinThinkMs { get; init; } = 1;
    public int MaxThinkMs { get; init; } = 30;
    public double ReadFraction { get; init; } = 0.5;
    public double DeleteFraction { get; init; } = 0.1;

    /// <summary>Deliberately broken mode: reads are served from whatever node they hit, no ReadIndex.
    /// Used to prove the linearizability checker catches stale reads.</summary>
    public bool UnsafeLocalReads { get; init; }
}

/// <summary>
/// A client that runs one operation at a time against the simulated cluster, like a real KvClient:
/// it follows NotLeader hints, retries on timeouts (writes keep the same seq, so retries are
/// idempotent) and gives up after a deadline. Every operation is recorded in the shared history.
/// </summary>
public sealed class SimClient
{
    private readonly SimCluster _cluster;
    private readonly int _id;
    private readonly SimClientOptions _options;
    private readonly List<Operation> _history;
    private readonly Func<int> _nextOpId;
    private int? _target;
    private long _seq;
    private int _written;
    private long _stopAt;
    private bool _running;

    // The operation in progress.
    private OpKind _kind;
    private string _key = "";
    private string? _value;
    private long _opSeq;
    private long _callTime;
    private int _opId;
    private int _attempt;
    private bool _busy;

    public long Completed { get; private set; }

    public bool Busy => _busy;

    /// <summary>
    /// Ends the run for this client. A write still in flight may already have taken effect (another
    /// client may even have read it), so it is recorded with an unknown outcome rather than dropped.
    /// </summary>
    public void Abandon()
    {
        if (!_busy) return;
        _busy = false;
        if (_kind != OpKind.Get)
            _history.Add(new Operation(_opId, _id, _kind, _key, _value, null, _callTime, long.MaxValue));
    }
    public long GaveUp { get; private set; }

    public SimClient(SimCluster cluster, int id, SimClientOptions options, List<Operation> history, Func<int> nextOpId)
    {
        _cluster = cluster;
        _id = id;
        _options = options;
        _history = history;
        _nextOpId = nextOpId;
    }

    public void Start(long stopAt)
    {
        _stopAt = stopAt;
        if (_running) return; // the loop is still alive (an op in flight or about to start): it picks up the new stop time
        _running = true;
        _cluster.Scheduler.After(_cluster.Random.Next(1, 20), NextOperation);
    }

    /// <summary>Stops issuing new operations; one in flight still completes.</summary>
    public void Stop() => _stopAt = 0;

    private Random Rng => _cluster.Random;

    private void NextOperation()
    {
        if (_cluster.Now >= _stopAt)
        {
            _running = false;
            return;
        }
        double roll = Rng.NextDouble();
        _kind = roll < _options.ReadFraction ? OpKind.Get
            : roll < _options.ReadFraction + _options.DeleteFraction ? OpKind.Delete
            : OpKind.Put;
        _key = $"k{Rng.Next(_options.Keys)}";
        _value = _kind == OpKind.Put ? $"c{_id}-{++_written}" : null; // unique values make histories easy to check
        _opSeq = _kind == OpKind.Get ? 0 : ++_seq;
        _callTime = _cluster.Now;
        _opId = _nextOpId();
        _attempt = 0;
        _busy = true;
        Attempt();
    }

    private void Attempt()
    {
        int attempt = ++_attempt;
        if (_cluster.Now - _callTime >= _options.OperationTimeoutMs)
        {
            GiveUp();
            return;
        }

        int opId = _opId;
        int node = _target ?? _cluster.Ids[Rng.Next(_cluster.Ids.Length)];
        int incarnation = _cluster.Node(node).Incarnation;
        long requestLatency = Latency();
        var kind = _kind;
        byte[] key = Encoding.UTF8.GetBytes(_key);
        var command = kind switch
        {
            OpKind.Put => KvCommand.Put(key, Encoding.UTF8.GetBytes(_value!), _id, _opSeq, _opSeq - 1),
            OpKind.Delete => KvCommand.Delete(key, _id, _opSeq, _opSeq - 1),
            _ => null,
        };

        _cluster.Scheduler.After(requestLatency, () =>
        {
            // The request arrives; a node that is down (or restarted since) never answers.
            _cluster.OnNode(node, incarnation, server =>
            {
                if (command is not null)
                {
                    server.Write(command, outcome => Reply(() => OnWrite(opId, attempt, node, outcome)));
                }
                else if (_options.UnsafeLocalReads)
                {
                    byte[]? local = server.ReadLocal(key);
                    Reply(() => OnRead(opId, attempt, node, new ReadOutcome.Value(local)));
                }
                else
                {
                    server.Read(key, outcome => Reply(() => OnRead(opId, attempt, node, outcome)));
                }
            });
        });

        _cluster.Scheduler.After(_options.AttemptTimeoutMs, () =>
        {
            if (!_busy || _opId != opId || _attempt != attempt) return;
            _target = null; // that node may be dead or partitioned: try elsewhere
            Attempt();
        });
    }

    private void Reply(Action handle) => _cluster.Scheduler.After(Latency(), handle);

    private long Latency() => Rng.Next(_cluster.Options.MinLatencyMs, _cluster.Options.MaxLatencyMs + 1);

    private void OnWrite(int opId, int attempt, int node, WriteOutcome outcome)
    {
        if (!_busy || opId != _opId) return; // a late reply for an operation that already finished
        switch (outcome)
        {
            case WriteOutcome.Committed:
                // Any attempt's success counts: every attempt carried the same (client, seq).
                _target = node;
                Finish(output: null);
                break;
            case WriteOutcome.NotLeader n when attempt == _attempt:
                Redirect(n.LeaderId, node);
                break;
        }
    }

    private void OnRead(int opId, int attempt, int node, ReadOutcome outcome)
    {
        if (!_busy || opId != _opId) return;
        switch (outcome)
        {
            case ReadOutcome.Value v:
                // A confirmed read from any attempt happened within this operation's interval.
                _target = node;
                Finish(v.Data is null ? null : Encoding.UTF8.GetString(v.Data));
                break;
            case ReadOutcome.NotLeader n when attempt == _attempt:
                Redirect(n.LeaderId, node);
                break;
        }
    }

    private void Redirect(int leaderId, int from)
    {
        _target = leaderId != 0 && leaderId != from ? leaderId : null;
        int opId = _opId;
        _cluster.Scheduler.After(_target is null ? Rng.Next(10, 40) : 1, () =>
        {
            if (_busy && _opId == opId) Attempt();
        });
    }

    private void Finish(string? output)
    {
        _busy = false;
        Completed++;
        _history.Add(new Operation(_opId, _id, _kind, _key, _value, _kind == OpKind.Get ? output : null, _callTime, _cluster.Now));
        _cluster.Scheduler.After(Rng.Next(_options.MinThinkMs, _options.MaxThinkMs + 1), NextOperation);
    }

    private void GiveUp()
    {
        _busy = false;
        GaveUp++;
        // A write we gave up on may still commit later: record it with an unknown (infinite) return.
        // A read that never returned has no effect and tells us nothing: leave it out.
        if (_kind != OpKind.Get)
            _history.Add(new Operation(_opId, _id, _kind, _key, _value, null, _callTime, long.MaxValue));
        _target = null;
        _cluster.Scheduler.After(Rng.Next(_options.MinThinkMs, _options.MaxThinkMs + 1), NextOperation);
    }
}
