using BenchmarkDotNet.Attributes;
using Kv.Raft;
using Kv.Raft.StateMachine;
using Kv.Simulator;
using Kv.Simulator.Checking;

namespace Kv.Benchmarks;

/// <summary>
/// Raft's own CPU cost with zero I/O: three in-memory nodes passing messages directly. This is the
/// ceiling the protocol logic imposes; real throughput is bounded by fsync and the network.
/// </summary>
[MemoryDiagnoser]
public class RaftBenchmarks
{
    private RaftNode[] _nodes = [];
    private readonly Queue<RaftMessage> _wire = new();
    private byte[] _command = [];

    [GlobalSetup]
    public void Setup()
    {
        int[] members = [1, 2, 3];
        _nodes = members.Select(id => new RaftNode(new RaftConfig { Id = id, Members = members, RandomSeed = 1 })).ToArray();
        _command = KvCommand.Put("key"u8.ToArray(), new byte[100], 1, 1, 0).Encode();
        while (_nodes.All(n => n.Role != Role.Leader))
        {
            foreach (var n in _nodes) n.Tick();
            Pump();
        }
    }

    [Benchmark(Description = "Commit 1 entry on 3 nodes (propose→replicate→ack→commit)")]
    public long CommitOne()
    {
        var leader = _nodes.First(n => n.Role == Role.Leader);
        leader.Propose(_command);
        Pump();
        return leader.CommitIndex;
    }

    [Benchmark(Description = "Commit a batch of 100 entries", OperationsPerInvoke = 100)]
    public long CommitBatch()
    {
        var leader = _nodes.First(n => n.Role == Role.Leader);
        for (int i = 0; i < 100; i++) leader.Propose(_command);
        Pump();
        return leader.CommitIndex;
    }

    [Benchmark(Description = "ReadIndex round (leadership confirmation)")]
    public int ReadIndex()
    {
        var leader = _nodes.First(n => n.Role == Role.Leader);
        leader.RequestRead(1);
        Pump();
        return 0;
    }

    private void Pump()
    {
        bool progress = true;
        while (progress)
        {
            progress = false;
            foreach (var n in _nodes)
            {
                if (!n.HasReady) continue;
                foreach (var m in n.TakeReady().Messages) _wire.Enqueue(m);
                progress = true;
            }
            while (_wire.TryDequeue(out var m))
            {
                _nodes[m.To - 1].Step(m);
                progress = true;
            }
        }
        // Keep the in-memory logs from growing without bound across millions of iterations.
        foreach (var n in _nodes)
        {
            if (n.AppliedIndex - n.SnapshotIndex > 10_000)
                n.CompactLog(new Snapshot(n.AppliedIndex, n.TryGetEntry(n.AppliedIndex)!.Term, []));
        }
    }
}

/// <summary>Cost of the testing machinery itself: a full simulated chaos run, and checking its history.</summary>
public class SimulationBenchmarks
{
    private IReadOnlyList<Operation> _history = [];

    [GlobalSetup]
    public void Setup() => _history = Simulation.Run(new SimulationOptions { Seed = 42 }).History;

    [Benchmark(Description = "Simulate 11 s of a 5-node cluster under chaos")]
    public int SimulateChaosRun() => Simulation.Run(new SimulationOptions { Seed = 42 }).History.Count;

    [Benchmark(Description = "Linearizability check of that history")]
    public bool CheckHistory() => LinearizabilityChecker.Check(_history).Linearizable;
}
