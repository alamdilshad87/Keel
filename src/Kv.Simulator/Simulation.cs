using System.Security.Cryptography;
using System.Text;
using Kv.Raft;
using Kv.Simulator.Checking;

namespace Kv.Simulator;

public sealed record SimulationOptions
{
    public int Seed { get; init; } = 1;
    public int Clients { get; init; } = 5;

    /// <summary>Faults are injected from t=0 until this time…</summary>
    public long ChaosMs { get; init; } = 8_000;

    /// <summary>…then the network heals, every node restarts, and the cluster must make progress and converge.</summary>
    public long QuietMs { get; init; } = 3_000;

    /// <summary>Average gap between fault injections during the chaos phase.</summary>
    public int MeanFaultIntervalMs { get; init; } = 400;

    public int MaxNodesDown { get; init; } = 2;
    public double MaxDropRate { get; init; } = 0.15;

    public SimClusterOptions Cluster { get; init; } = new() { DuplicateRate = 0.01 };
    public SimClientOptions Client { get; init; } = new();
}

public sealed record SimulationResult(
    int Seed,
    IReadOnlyList<Operation> History,
    CheckResult Linearizability,
    IReadOnlyList<string> Timeline,
    long OpsCompleted,
    long OpsCompletedAfterChaos,
    long OpsGivenUp,
    int Elections,
    long MessagesSent,
    long MessagesDropped,
    long SnapshotsInstalled,
    long SimulatedEvents,
    bool Converged,
    string Fingerprint)
{
    public string Summary =>
        $"seed {Seed}: {OpsCompleted} ops ok ({OpsCompletedAfterChaos} after chaos), {OpsGivenUp} gave up, {Elections} elections, " +
        $"{MessagesSent} msgs ({MessagesDropped} dropped), {SnapshotsInstalled} snapshots installed, converged={Converged}, {Linearizability.Describe().Split('\n')[0]}";
}

/// <summary>
/// One seeded chaos run: a 5-node cluster, concurrent clients, and randomly injected crashes,
/// restarts, partitions (including isolating the leader) and message loss, all on simulated time.
/// Everything derives from <see cref="SimulationOptions.Seed"/>, so any failure replays exactly.
/// Afterwards the recorded client history is checked for linearizability.
/// </summary>
public static class Simulation
{
    public static SimulationResult Run(SimulationOptions options)
    {
        var cluster = new SimCluster(options.Cluster with { Seed = options.Seed });
        var rng = cluster.Random;
        var timeline = new List<string>();
        cluster.OnEvent = e =>
        {
            if (e is SimEvent.Fault f) timeline.Add($"t={f.Time,6}: {f.Description}");
        };

        var history = new List<Operation>();
        int nextOpId = 0;
        long stopClientsAt = options.ChaosMs + options.QuietMs;
        var clients = Enumerable.Range(1, options.Clients)
            .Select(id => new SimClient(cluster, id, options.Client, history, () => nextOpId++))
            .ToList();
        foreach (var c in clients) c.Start(stopClientsAt);

        // Chaos phase.
        long next = rng.Next(100, 2 * options.MeanFaultIntervalMs);
        while (next < options.ChaosMs)
        {
            cluster.Scheduler.RunUntil(next);
            InjectFault(cluster, options, rng, timeline);
            next += rng.Next(50, 2 * options.MeanFaultIntervalMs);
        }
        cluster.Scheduler.RunUntil(options.ChaosMs);

        // Quiet phase: everything comes back. The system must recover on its own.
        cluster.Heal();
        cluster.DropRate = 0;
        foreach (int id in cluster.Ids) cluster.Restart(id);
        long completedBefore = clients.Sum(c => c.Completed);
        cluster.Scheduler.RunUntil(stopClientsAt);
        long completedAfter = clients.Sum(c => c.Completed) - completedBefore;

        // Let in-flight operations finish (they time out at worst), then wait for every node to apply
        // everything the leader committed. Anything still unanswered is recorded as outcome-unknown:
        // leaving it out would let a read observe a write the history doesn't contain.
        long deadline = stopClientsAt + options.Client.OperationTimeoutMs + 5_000;
        bool converged = false;
        for (long t = stopClientsAt; t < deadline && !(converged && clients.All(c => !c.Busy)); t += 50)
        {
            cluster.Scheduler.RunUntil(t);
            converged = Converged(cluster);
        }
        foreach (var c in clients) c.Abandon();

        var check = LinearizabilityChecker.Check(history);
        return new SimulationResult(
            options.Seed,
            history,
            check,
            timeline,
            clients.Sum(c => c.Completed),
            completedAfter,
            clients.Sum(c => c.GaveUp),
            cluster.Elections,
            cluster.MessagesSent,
            cluster.MessagesDropped,
            cluster.Nodes.Sum(n => n.Server?.SnapshotsInstalled ?? 0),
            cluster.Scheduler.EventsRun,
            converged,
            Fingerprint(history, cluster));
    }

    private static void InjectFault(SimCluster cluster, SimulationOptions options, Random rng, List<string> timeline)
    {
        var up = cluster.Nodes.Where(n => n.Up).Select(n => n.Id).ToList();
        var down = cluster.Nodes.Where(n => !n.Up).Select(n => n.Id).ToList();
        switch (rng.Next(9))
        {
            case 0 or 1 when down.Count < options.MaxNodesDown && up.Count > 0:
                cluster.Crash(up[rng.Next(up.Count)]);
                break;
            case 0 or 1 or 2 when down.Count > 0:
                cluster.Restart(down[rng.Next(down.Count)]);
                break;
            case 3:
                {
                    cluster.Heal();
                    int size = rng.Next(1, cluster.Ids.Length / 2 + 1); // a minority side; the rest is the majority
                    cluster.Partition(cluster.Ids.OrderBy(_ => rng.Next()).Take(size).ToList());
                    break;
                }
            case 4 when cluster.Leader is { } leader:
                cluster.Heal();
                cluster.Isolate(leader.Id); // the classic: a deposed leader that doesn't know it yet
                break;
            case 5 or 6:
                cluster.Heal();
                break;
            case 7:
                cluster.DropRate = rng.NextDouble() * options.MaxDropRate;
                timeline.Add($"t={cluster.Now,6}: drop rate {cluster.DropRate:P0}");
                break;
            case 8 when up.Count >= 2:
                {
                    // Cut a single link: asymmetric reachability, a common cause of stuck elections.
                    int a = up[rng.Next(up.Count)], b = up[rng.Next(up.Count)];
                    if (a != b)
                    {
                        cluster.Cut(a, b);
                        timeline.Add($"t={cluster.Now,6}: cut link {a}<->{b}");
                    }
                    break;
                }
        }
    }

    /// <summary>Every node applied everything the leader committed, and all hold identical data.</summary>
    public static bool Converged(SimCluster cluster)
    {
        if (cluster.Leader is not { } leader) return false;
        long commit = leader.Raft!.CommitIndex;
        if (cluster.Nodes.Any(n => !n.Up || n.StateMachine!.AppliedIndex != commit)) return false;
        var reference = SimCluster.Dump(leader.StateMachine!);
        return cluster.Nodes.All(n => SimCluster.Dump(n.StateMachine!).SequenceEqual(reference));
    }

    /// <summary>Hash of everything observable; equal fingerprints mean the two runs were identical.</summary>
    private static string Fingerprint(List<Operation> history, SimCluster cluster)
    {
        var sb = new StringBuilder();
        foreach (var op in history) sb.AppendLine(op.ToString());
        sb.Append(cluster.Scheduler.EventsRun).Append('/').Append(cluster.MessagesSent).Append('/').Append(cluster.Elections);
        return Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(sb.ToString())))[..16];
    }
}
