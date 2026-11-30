using System.Text;
using Kv.Raft;
using Kv.Raft.Server;
using Kv.Raft.StateMachine;
using Kv.Simulator;
using Kv.Simulator.Checking;

namespace Kv.Visualizer.Engine;

/// <summary>A message on the wire, drawn as a dot moving from sender to receiver.</summary>
public sealed record InFlight(int From, int To, string Kind, string Css, long SentAt, long DeliverAt);

public sealed record LogLine(long Time, string Css, string Text);

/// <summary>
/// The browser's view of a <see cref="SimCluster"/>: advances simulated time from animation frames,
/// tracks messages in flight for drawing, and turns UI clicks into faults and client requests.
/// Timings are slowed down (≈100 ms network hops, 0.5–1 s election timeouts) so humans can follow.
/// </summary>
public sealed class VisualSimulation
{
    private const int MaxLog = 300;
    private readonly List<InFlight> _inFlight = [];
    private readonly LinkedList<LogLine> _log = new();
    private readonly List<Operation> _history = [];
    private readonly List<SimClient> _clients = [];
    private int _nextOpId;
    private long _manualSeq;

    public SimCluster Cluster { get; private set; } = null!;
    public int Seed { get; private set; }
    public IReadOnlyList<InFlight> InFlight => _inFlight;
    public IEnumerable<LogLine> Log => _log;
    public IReadOnlyList<Operation> History => _history;
    public bool ClientLoad { get; private set; }
    public string? CheckResult { get; private set; }
    public bool? CheckPassed { get; private set; }
    public long Delivered { get; private set; }
    public long Dropped { get; private set; }

    public VisualSimulation(int seed) => Reset(seed);

    public void Reset(int seed)
    {
        Seed = seed;
        _inFlight.Clear();
        _log.Clear();
        _history.Clear();
        _clients.Clear();
        CheckResult = null;
        CheckPassed = null;
        Delivered = Dropped = 0;
        ClientLoad = false;

        Cluster = new SimCluster(new SimClusterOptions
        {
            Nodes = 5,
            Seed = seed,
            TickMs = 50,
            ClockDrift = 0.1,
            ElectionTicks = 10,   // 500–1000 ms
            HeartbeatTicks = 3,   // 150 ms
            MinLatencyMs = 60,
            MaxLatencyMs = 140,
            SlowMessageRate = 0.01,
            SnapshotThreshold = 40, // small, so InstallSnapshot shows up after a node misses a few writes
            SnapshotChunkBytes = 256,
        });
        Cluster.OnEvent = OnEvent;
        for (int i = 1; i <= 3; i++)
        {
            _clients.Add(new SimClient(Cluster, i, new SimClientOptions
            {
                Keys = 4,
                AttemptTimeoutMs = 1_500,
                OperationTimeoutMs = 6_000,
                MinThinkMs = 300,
                MaxThinkMs = 1_200,
                ReadFraction = 0.4,
            }, _history, () => _nextOpId++));
        }
        Add(0, "info", $"Cluster of 5 nodes started (seed {seed}). Waiting for the first election…");
    }

    public long Now => Cluster.Now;

    /// <summary>Advances simulated time and forgets messages that arrived.</summary>
    public void Advance(long simulatedMs)
    {
        Cluster.Scheduler.RunUntil(Cluster.Now + simulatedMs);
        _inFlight.RemoveAll(m => m.DeliverAt <= Cluster.Now);
    }

    // ---------------------------------------------------------------- user actions

    public void ToggleNode(int id)
    {
        var node = Cluster.Node(id);
        if (node.Up) Cluster.Crash(id);
        else Cluster.Restart(id);
    }

    public void ToggleLink(int a, int b)
    {
        if (Cluster.IsCut(a, b))
        {
            Cluster.Restore(a, b);
            Add(Now, "fault", $"link {a}↔{b} restored");
        }
        else
        {
            Cluster.Cut(a, b);
            Add(Now, "fault", $"link {a}↔{b} cut");
        }
    }

    public void IsolateLeader()
    {
        if (Cluster.Leader is { } leader) Cluster.Isolate(leader.Id);
        else Add(Now, "warn", "no leader to isolate");
    }

    public void SplitBrain() => Cluster.Partition(Cluster.Ids.Take(2).ToList());

    public void Heal()
    {
        Cluster.Heal();
        Cluster.DropRate = 0;
    }

    public void SetDropRate(double rate) => Cluster.DropRate = rate;

    public void SetClientLoad(bool on)
    {
        ClientLoad = on;
        foreach (var c in _clients)
        {
            if (on) c.Start(long.MaxValue);
            else c.Stop();
        }
        Add(Now, "info", on ? "background clients started (3 clients, puts/gets/deletes on k0..k3)" : "background clients stopped");
    }

    /// <summary>A write from the UI. Goes to the leader (if any); recorded in the history like any client op.</summary>
    public void Put(string key, string value)
    {
        if (Cluster.Leader is not { } leader)
        {
            Add(Now, "warn", "no leader right now: the write would be refused (a real client retries)");
            return;
        }
        long seq = ++_manualSeq;
        long call = Now;
        int opId = _nextOpId++;
        var command = KvCommand.Put(Encoding.UTF8.GetBytes(key), Encoding.UTF8.GetBytes(value), clientId: 99, seq, seq - 1);
        Add(Now, "client", $"client → n{leader.Id}: put {key}={value}");
        Cluster.OnNode(leader.Id, leader.Incarnation, s => s.Write(command, outcome =>
        {
            if (outcome is WriteOutcome.Committed c)
            {
                _history.Add(new Operation(opId, 99, OpKind.Put, key, value, null, call, Now));
                Add(Now, "commit", $"put {key}={value} committed at index {c.Index} (majority stored it)");
            }
            else
            {
                _history.Add(new Operation(opId, 99, OpKind.Put, key, value, null, call, long.MaxValue));
                Add(Now, "warn", $"put {key}={value}: n{leader.Id} lost leadership before it committed (outcome unknown)");
            }
        }));
    }

    public void Get(string key)
    {
        if (Cluster.Leader is not { } leader)
        {
            Add(Now, "warn", "no leader right now: linearizable reads need one");
            return;
        }
        long call = Now;
        int opId = _nextOpId++;
        Add(Now, "client", $"client → n{leader.Id}: get {key} (ReadIndex: confirm leadership with a heartbeat round)");
        Cluster.OnNode(leader.Id, leader.Incarnation, s => s.Read(Encoding.UTF8.GetBytes(key), outcome =>
        {
            if (outcome is ReadOutcome.Value v)
            {
                string? text = v.Data is null ? null : Encoding.UTF8.GetString(v.Data);
                _history.Add(new Operation(opId, 99, OpKind.Get, key, null, text, call, Now));
                Add(Now, "commit", $"get {key} → {text ?? "(not found)"}");
            }
            else
            {
                Add(Now, "warn", $"get {key}: n{leader.Id} could not confirm it is still leader");
            }
        }));
    }

    public void Check()
    {
        var result = LinearizabilityChecker.Check(_history);
        CheckPassed = result.Linearizable;
        CheckResult = result.Linearizable
            ? $"✓ {_history.Count} operations: linearizable ({result.StatesExplored:N0} states explored)"
            : "✗ " + result.Describe();
        Add(Now, result.Linearizable ? "commit" : "warn", CheckResult.Split('\n')[0]);
    }

    // ---------------------------------------------------------------- event feed

    private void OnEvent(SimEvent e)
    {
        switch (e)
        {
            case SimEvent.Sent s:
                var (kind, css) = Describe(s.Message);
                _inFlight.Add(new InFlight(s.Message.From, s.Message.To, kind, css, s.Time, s.DeliverAt));
                break;
            case SimEvent.Delivered:
                Delivered++;
                break;
            case SimEvent.Dropped d:
                Dropped++;
                break;
            case SimEvent.Fault f:
                Add(f.Time, "fault", f.Description);
                break;
            case SimEvent.RoleChanged r:
                string text = r.Role switch
                {
                    Role.Leader => $"n{r.Node} became LEADER for term {r.Term}",
                    Role.Candidate => $"n{r.Node} starts an election for term {r.Term}",
                    Role.PreCandidate => $"n{r.Node} timed out: pre-vote (would I win term {r.Term + 1}?)",
                    _ => $"n{r.Node} is a follower (term {r.Term})",
                };
                if (r.Role != Role.Follower || Cluster.Node(r.Node).Up)
                    Add(r.Time, r.Role == Role.Leader ? "leader" : r.Role == Role.Follower ? "info" : "election", text);
                break;
        }
    }

    public static (string Kind, string Css) Describe(RaftMessage m) => m switch
    {
        RequestVote { PreVote: true } => ("PreVote", "vote"),
        RequestVote => ("RequestVote", "vote"),
        RequestVoteResponse r => (r.Granted ? "vote ✓" : "vote ✗", "vote-reply"),
        AppendEntries { Entries.Count: > 0 } a => ($"Append ×{a.Entries.Count}", "append"),
        AppendEntries => ("Heartbeat", "heartbeat"),
        AppendEntriesResponse r => (r.Success ? "ack" : "nack", "append-reply"),
        InstallSnapshot s => ($"Snapshot @{s.LastIncludedIndex}", "snapshot"),
        InstallSnapshotResponse => ("snap ack", "append-reply"),
        _ => (m.GetType().Name, "heartbeat"),
    };

    private void Add(long time, string css, string text)
    {
        _log.AddFirst(new LogLine(time, css, text));
        while (_log.Count > MaxLog) _log.RemoveLast();
    }
}
