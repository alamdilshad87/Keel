using System.Text;
using Kv.Raft;
using Kv.Raft.Server;
using Kv.Raft.StateMachine;

namespace Kv.Simulator;

public sealed record SimClusterOptions
{
    public int Nodes { get; init; } = 5;
    public int Seed { get; init; } = 1;

    /// <summary>Nominal tick length. Each node's clock runs at its own rate within ±<see cref="ClockDrift"/>.</summary>
    public int TickMs { get; init; } = 10;
    public double ClockDrift { get; init; } = 0.2;
    public int ElectionTicks { get; init; } = 10;
    public int HeartbeatTicks { get; init; } = 2;

    public int MinLatencyMs { get; init; } = 1;
    public int MaxLatencyMs { get; init; } = 12;

    /// <summary>Chance that a message is delayed by an extra 50–150 ms (and so overtaken by later ones).</summary>
    public double SlowMessageRate { get; init; } = 0.02;
    public double DropRate { get; init; }
    public double DuplicateRate { get; init; }

    public long SnapshotThreshold { get; init; } = 200;
    public int SnapshotChunkBytes { get; init; } = 512;
    public bool PreVote { get; init; } = true;
    public bool CheckQuorum { get; init; } = true;
}

/// <summary>What happened, for the visualizer and for failure reports.</summary>
public abstract record SimEvent(long Time)
{
    public sealed record Sent(long Time, RaftMessage Message, long DeliverAt) : SimEvent(Time);
    public sealed record Delivered(long Time, RaftMessage Message) : SimEvent(Time);
    public sealed record Dropped(long Time, RaftMessage Message, string Reason) : SimEvent(Time);
    public sealed record Fault(long Time, string Description) : SimEvent(Time);
    public sealed record RoleChanged(long Time, int Node, Role Role, long Term) : SimEvent(Time);
}

/// <summary>Thrown the moment a Raft safety property is violated during a simulation.</summary>
public sealed class SafetyViolationException(string message) : Exception(message);

/// <summary>
/// N real <see cref="RaftServer"/>s (the same code the gRPC node runs) wired to a simulated network
/// and clock. Supports crashes (memory lost, simulated disk kept), restarts, partitions, message
/// loss, duplication and reordering. Checks Election Safety and State Machine Safety continuously.
/// </summary>
public sealed class SimCluster
{
    public sealed class SimNode
    {
        internal SimNode(int id) => Id = id;

        public int Id { get; }
        public bool Up { get; internal set; }
        public int Incarnation { get; internal set; }
        public SimStorage Storage { get; } = new();
        public RaftServer? Server { get; internal set; }
        public InMemoryKvStateMachine? StateMachine { get; internal set; }
        internal int TickMs { get; set; }
        internal Role LastRole { get; set; } = Role.Follower;
        internal long LastTerm { get; set; }

        public RaftNode? Raft => Server?.Node;
    }

    private readonly Random _random;
    private readonly HashSet<(int From, int To)> _cut = [];
    private readonly Dictionary<long, int> _leaderOfTerm = [];
    private readonly Dictionary<long, (long Term, int Hash)> _appliedAt = [];

    public SimClusterOptions Options { get; }
    public SimScheduler Scheduler { get; } = new();
    public IReadOnlyList<SimNode> Nodes { get; }
    public int[] Ids { get; }
    public double DropRate { get; set; }
    public long MessagesSent { get; private set; }
    public long MessagesDropped { get; private set; }
    public int Elections => _leaderOfTerm.Count;

    /// <summary>Raised for every message and fault; leave null for speed.</summary>
    public Action<SimEvent>? OnEvent { get; set; }

    public long Now => Scheduler.Now;

    public SimCluster(SimClusterOptions options)
    {
        Options = options;
        _random = new Random(options.Seed);
        DropRate = options.DropRate;
        Ids = Enumerable.Range(1, options.Nodes).ToArray();
        Nodes = Ids.Select(id => new SimNode(id)).ToList();
        foreach (var node in Nodes) Start(node);
    }

    public SimNode Node(int id) => Nodes[id - 1];

    /// <summary>The highest-term node that currently believes it leads (there may briefly be a stale one).</summary>
    public SimNode? Leader => Nodes.Where(n => n.Up && n.Raft!.Role == Role.Leader).MaxBy(n => n.Raft!.Term);

    public Random Random => _random;

    // ---------------------------------------------------------------- faults

    public void Crash(int id)
    {
        var node = Node(id);
        if (!node.Up) return;
        node.Up = false;
        node.Server = null; // memory gone; pending client callbacks die with it
        node.StateMachine = null;
        node.Incarnation++;
        Emit(new SimEvent.Fault(Now, $"crash node {id}"));
    }

    public void Restart(int id)
    {
        var node = Node(id);
        if (node.Up) return;
        Start(node);
        Emit(new SimEvent.Fault(Now, $"restart node {id}"));
    }

    public void Cut(int a, int b)
    {
        _cut.Add((a, b));
        _cut.Add((b, a));
    }

    public void Isolate(int id)
    {
        foreach (int other in Ids.Where(o => o != id)) Cut(id, other);
        Emit(new SimEvent.Fault(Now, $"isolate node {id}"));
    }

    public void Partition(IReadOnlyCollection<int> side)
    {
        foreach (int a in side)
            foreach (int b in Ids.Except(side))
                Cut(a, b);
        Emit(new SimEvent.Fault(Now, $"partition {{{string.Join(",", side)}}} | {{{string.Join(",", Ids.Except(side))}}}"));
    }

    public void Heal()
    {
        _cut.Clear();
        Emit(new SimEvent.Fault(Now, "heal network"));
    }

    public void Restore(int a, int b)
    {
        _cut.Remove((a, b));
        _cut.Remove((b, a));
    }

    public bool IsCut(int a, int b) => _cut.Contains((a, b));

    // ---------------------------------------------------------------- client entry points

    /// <summary>Runs <paramref name="work"/> against a node's server if it is up, then processes its Ready.</summary>
    public bool OnNode(int id, int incarnation, Action<RaftServer> work)
    {
        var node = Node(id);
        if (!node.Up || node.Incarnation != incarnation) return false;
        work(node.Server!);
        AfterInput(node);
        return true;
    }

    // ---------------------------------------------------------------- internals

    private void Start(SimNode node)
    {
        node.StateMachine = new InMemoryKvStateMachine(); // volatile: rebuilt from snapshot + log on restart
        var config = new RaftConfig
        {
            Id = node.Id,
            Members = Ids,
            ElectionTicks = Options.ElectionTicks,
            HeartbeatTicks = Options.HeartbeatTicks,
            SnapshotChunkBytes = Options.SnapshotChunkBytes,
            PreVote = Options.PreVote,
            CheckQuorum = Options.CheckQuorum,
            RandomSeed = unchecked(Options.Seed * 1_000_003 + node.Id * 7_919 + node.Incarnation * 104_729), // not HashCode: that is randomized per process
        };
        int id = node.Id;
        node.Server = new RaftServer(config, node.Storage, new CheckedStateMachine(node.StateMachine, this, id),
            messages => Send(id, messages), Options.SnapshotThreshold);
        node.Up = true;
        double drift = 1 + (_random.NextDouble() * 2 - 1) * Options.ClockDrift;
        node.TickMs = Math.Max(1, (int)Math.Round(Options.TickMs * drift));
        int incarnation = node.Incarnation;
        Scheduler.After(_random.Next(node.TickMs), () => Tick(id, incarnation));
        AfterInput(node);
    }

    private void Tick(int id, int incarnation)
    {
        var node = Node(id);
        if (!node.Up || node.Incarnation != incarnation) return; // that incarnation crashed
        node.Server!.Tick();
        AfterInput(node);
        Scheduler.After(node.TickMs, () => Tick(id, incarnation));
    }

    private void AfterInput(SimNode node)
    {
        node.Server!.ProcessReady();
        var raft = node.Server.Node;
        if (raft.Role == Role.Leader)
        {
            if (_leaderOfTerm.TryGetValue(raft.Term, out int other) && other != node.Id)
                throw new SafetyViolationException($"Election Safety violated at t={Now}: nodes {other} and {node.Id} both lead term {raft.Term}");
            _leaderOfTerm[raft.Term] = node.Id;
        }
        if (raft.Role != node.LastRole || raft.Term != node.LastTerm)
        {
            node.LastRole = raft.Role;
            node.LastTerm = raft.Term;
            Emit(new SimEvent.RoleChanged(Now, node.Id, raft.Role, raft.Term));
        }
    }

    private void Send(int from, IReadOnlyList<RaftMessage> messages)
    {
        foreach (var m in messages)
        {
            MessagesSent++;
            if (_cut.Contains((from, m.To))) { Drop(m, "partitioned"); continue; }
            if (_random.NextDouble() < DropRate) { Drop(m, "lost"); continue; }
            int copies = _random.NextDouble() < Options.DuplicateRate ? 2 : 1;
            for (int c = 0; c < copies; c++)
            {
                long latency = _random.Next(Options.MinLatencyMs, Options.MaxLatencyMs + 1);
                if (_random.NextDouble() < Options.SlowMessageRate) latency += _random.Next(50, 151);
                long at = Now + latency;
                Emit(new SimEvent.Sent(Now, m, at));
                Scheduler.At(at, () => Deliver(m));
            }
        }
    }

    private void Deliver(RaftMessage m)
    {
        var target = Node(m.To);
        if (!target.Up) { Drop(m, "node down"); return; }
        if (_cut.Contains((m.From, m.To))) { Drop(m, "partitioned in flight"); return; }
        Emit(new SimEvent.Delivered(Now, m));
        target.Server!.Receive(m);
        AfterInput(target);
    }

    private void Drop(RaftMessage m, string reason)
    {
        MessagesDropped++;
        Emit(new SimEvent.Dropped(Now, m, reason));
    }

    private void Emit(SimEvent e) => OnEvent?.Invoke(e);

    /// <summary>State Machine Safety: every node that applies index i applies the same entry.</summary>
    internal void RecordApply(int node, LogEntry entry)
    {
        int hash = HashData(entry.Data);
        if (_appliedAt.TryGetValue(entry.Index, out var seen))
        {
            if (seen.Term != entry.Term || seen.Hash != hash)
                throw new SafetyViolationException($"State Machine Safety violated at t={Now}: node {node} applied index {entry.Index} term {entry.Term}, another node applied term {seen.Term}");
        }
        else
        {
            _appliedAt[entry.Index] = (entry.Term, hash);
        }
    }

    private static int HashData(byte[] data)
    {
        var h = new HashCode();
        h.AddBytes(data);
        return h.ToHashCode();
    }

    /// <summary>Wraps the state machine to check every applied entry against what other nodes applied.</summary>
    private sealed class CheckedStateMachine(InMemoryKvStateMachine inner, SimCluster cluster, int node) : IKvStateMachine
    {
        public long AppliedIndex => inner.AppliedIndex;
        public int ApproximateKeyCount => inner.ApproximateKeyCount;
        public bool NeedsRestore => inner.NeedsRestore;
        public byte[]? Get(ReadOnlySpan<byte> key) => inner.Get(key);
        public byte[] CreateSnapshot() => inner.CreateSnapshot();
        public void Restore(Snapshot snapshot) => inner.Restore(snapshot);

        public void Apply(LogEntry entry)
        {
            cluster.RecordApply(node, entry);
            inner.Apply(entry);
        }
    }

    /// <summary>A node's data as readable strings (for convergence checks and the visualizer).</summary>
    public static SortedDictionary<string, string> Dump(InMemoryKvStateMachine sm) =>
        new(sm.Data.ToDictionary(kv => Encoding.UTF8.GetString(kv.Key), kv => Encoding.UTF8.GetString(kv.Value)), StringComparer.Ordinal);
}
