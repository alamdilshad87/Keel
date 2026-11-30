using System.Text;

namespace Kv.Raft.Tests;

/// <summary>
/// A tiny deterministic harness: N <see cref="RaftNode"/>s, a FIFO "network" that can cut links or
/// drop messages, and a fake host per node that persists Ready output in memory and applies committed
/// commands to a list of strings. Every step checks two Raft safety properties:
/// Election Safety (at most one leader per term) and State Machine Safety (no two nodes ever apply
/// different entries at the same index).
/// </summary>
internal sealed class TestCluster
{
    public sealed class Host
    {
        public HardState HardState;
        public Snapshot? Snapshot;
        public List<LogEntry> Log = [];
        public List<string> Applied = [];
        public long AppliedIndex;
        public List<ReadState> Reads = [];
        public List<long> DroppedReads = [];
        public int SnapshotsInstalled;
    }

    private readonly Func<int, RaftConfig> _configFor;
    private readonly Queue<RaftMessage> _network = new();
    private readonly HashSet<(int From, int To)> _cut = [];
    private readonly Dictionary<long, int> _leaderByTerm = [];
    private readonly Dictionary<long, (long Term, string Data)> _appliedByIndex = [];

    public Dictionary<int, RaftNode> Nodes { get; } = [];
    public Dictionary<int, Host> Hosts { get; } = [];
    public HashSet<int> Down { get; } = [];
    public int[] Ids { get; }

    /// <summary>Extra drop rule, e.g. to lose specific message types.</summary>
    public Func<RaftMessage, bool>? Drop { get; set; }

    public long MessagesDelivered { get; private set; }

    public TestCluster(int size, Func<RaftConfig, RaftConfig>? configure = null, int seed = 1)
    {
        Ids = Enumerable.Range(1, size).ToArray();
        _configFor = id =>
        {
            var config = new RaftConfig { Id = id, Members = Ids, ElectionTicks = 10, HeartbeatTicks = 1, RandomSeed = seed };
            return configure?.Invoke(config) ?? config;
        };
        foreach (int id in Ids)
        {
            Nodes[id] = new RaftNode(_configFor(id));
            Hosts[id] = new Host();
        }
    }

    public RaftNode this[int id] => Nodes[id];

    // ---------------------------------------------------------------- driving

    public void Tick(int ticks = 1)
    {
        for (int t = 0; t < ticks; t++)
        {
            foreach (int id in Ids)
            {
                if (!Down.Contains(id)) Nodes[id].Tick();
            }
            Settle();
        }
    }

    /// <summary>Processes Ready output and delivers messages until the cluster is quiet.</summary>
    public void Settle()
    {
        for (int rounds = 0; rounds < 1_000_000; rounds++)
        {
            bool progress = false;
            foreach (int id in Ids)
            {
                if (Down.Contains(id) || !Nodes[id].HasReady) continue;
                HandleReady(id, Nodes[id].TakeReady());
                progress = true;
            }
            if (_network.TryDequeue(out var m))
            {
                Deliver(m);
                progress = true;
            }
            CheckElectionSafety();
            if (!progress) return;
        }
        throw new InvalidOperationException("cluster did not settle");
    }

    private void Deliver(RaftMessage m)
    {
        if (Down.Contains(m.To) || Down.Contains(m.From) || _cut.Contains((m.From, m.To))) return;
        if (Drop?.Invoke(m) == true) return;
        MessagesDelivered++;
        Nodes[m.To].Step(m);
    }

    private void HandleReady(int id, Ready ready)
    {
        var host = Hosts[id];
        if (ready.Snapshot is { } snap)
        {
            host.Snapshot = snap;
            host.Log.RemoveAll(e => e.Index <= snap.Index);
            host.Applied = DecodeState(snap.Data);
            host.AppliedIndex = snap.Index;
            host.SnapshotsInstalled++;
        }
        if (ready.EntriesFrom is long from)
        {
            host.Log.RemoveAll(e => e.Index >= from);
            host.Log.AddRange(ready.Entries);
        }
        if (ready.HardState is { } hs) host.HardState = hs;

        foreach (var m in ready.Messages) _network.Enqueue(m);

        foreach (var entry in ready.CommittedEntries)
        {
            if (entry.Index != host.AppliedIndex + 1)
                throw new InvalidOperationException($"node {id} applied {entry.Index} after {host.AppliedIndex}");
            string data = Encoding.UTF8.GetString(entry.Data);
            if (_appliedByIndex.TryGetValue(entry.Index, out var seen))
            {
                if (seen.Term != entry.Term || seen.Data != data)
                    throw new InvalidOperationException($"State Machine Safety violated at index {entry.Index}: ({seen.Term},{seen.Data}) vs ({entry.Term},{data}) on node {id}");
            }
            else
            {
                _appliedByIndex[entry.Index] = (entry.Term, data);
            }
            if (entry.Kind == EntryKind.Command) host.Applied.Add(data);
            host.AppliedIndex = entry.Index;
        }
        host.Reads.AddRange(ready.ReadStates);
        host.DroppedReads.AddRange(ready.DroppedReads);
    }

    private void CheckElectionSafety()
    {
        foreach (int id in Ids)
        {
            var node = Nodes[id];
            if (Down.Contains(id) || node.Role != Role.Leader) continue;
            if (_leaderByTerm.TryGetValue(node.Term, out int other) && other != id)
                throw new InvalidOperationException($"Election Safety violated: nodes {other} and {id} both lead term {node.Term}");
            _leaderByTerm[node.Term] = id;
        }
    }

    // ---------------------------------------------------------------- helpers

    public int? LeaderId()
    {
        var leaders = Ids.Where(id => !Down.Contains(id) && Nodes[id].Role == Role.Leader)
            .OrderByDescending(id => Nodes[id].Term).ToList();
        return leaders.Count == 0 ? null : leaders[0];
    }

    /// <summary>Ticks until a leader whose term is acknowledged by a majority exists; returns its id.</summary>
    public int WaitForLeader(int maxTicks = 500)
    {
        for (int t = 0; t < maxTicks; t++)
        {
            if (LeaderId() is int id && Ids.Count(n => !Down.Contains(n) && Nodes[n].LeaderId == id && Nodes[n].Term == Nodes[id].Term) > Ids.Length / 2)
                return id;
            Tick();
        }
        throw new TimeoutException("no leader elected");
    }

    public ProposeResult Propose(int id, string command)
    {
        var result = Nodes[id].Propose(Encoding.UTF8.GetBytes(command));
        Settle();
        return result;
    }

    /// <summary>Proposes on the current leader and ticks until a majority has applied it.</summary>
    public void Commit(string command, int maxTicks = 200)
    {
        int leader = WaitForLeader();
        var accepted = Assert.IsType<ProposeResult.Accepted>(Propose(leader, command));
        for (int t = 0; t < maxTicks; t++)
        {
            if (Ids.Count(id => !Down.Contains(id) && Hosts[id].AppliedIndex >= accepted.Index) > Ids.Length / 2) return;
            Tick();
        }
        throw new TimeoutException($"'{command}' was not applied everywhere");
    }

    /// <summary>Ticks until every live node has applied everything the leader has committed.</summary>
    public void WaitForConvergence(int maxTicks = 1_000)
    {
        for (int t = 0; t < maxTicks; t++)
        {
            if (LeaderId() is int leader)
            {
                long commit = Nodes[leader].CommitIndex;
                if (Ids.Where(id => !Down.Contains(id)).All(id => Hosts[id].AppliedIndex == commit)) return;
            }
            Tick();
        }
        throw new TimeoutException("cluster did not converge");
    }

    public void Cut(int a, int b)
    {
        _cut.Add((a, b));
        _cut.Add((b, a));
    }

    public void Isolate(int id)
    {
        foreach (int other in Ids)
        {
            if (other != id) Cut(id, other);
        }
    }

    public void Partition(int[] left, int[] right)
    {
        foreach (int a in left)
            foreach (int b in right)
                Cut(a, b);
    }

    public void Heal() => _cut.Clear();

    /// <summary>Stops a node: its in-memory state is lost, only the host's "disk" survives.</summary>
    public void Crash(int id) => Down.Add(id);

    /// <summary>Rebuilds a crashed node from its persisted state, like a process restart.</summary>
    public void Restart(int id)
    {
        var host = Hosts[id];
        Nodes[id] = new RaftNode(_configFor(id), new RaftInitialState(host.HardState, host.Snapshot, host.Log.ToList(), host.AppliedIndex));
        Down.Remove(id);
    }

    /// <summary>Snapshots node <paramref name="id"/>'s applied state and compacts its log (what a real host does periodically).</summary>
    public void TakeSnapshot(int id)
    {
        var host = Hosts[id];
        long index = host.AppliedIndex;
        long term = Nodes[id].TryGetEntry(index)?.Term ?? host.Snapshot?.Term ?? 0;
        var snapshot = new Snapshot(index, term, EncodeState(host.Applied));
        Nodes[id].CompactLog(snapshot);
        host.Snapshot = snapshot;
        host.Log.RemoveAll(e => e.Index <= index);
    }

    public static byte[] EncodeState(List<string> applied) => Encoding.UTF8.GetBytes(string.Join('\n', applied));

    public static List<string> DecodeState(byte[] data) =>
        data.Length == 0 ? [] : Encoding.UTF8.GetString(data).Split('\n').ToList();
}
