namespace Kv.Raft.Tests;

public class SnapshotTests
{
    private static RaftConfig SmallChunks(RaftConfig c) => c with { SnapshotChunkBytes = 16 };

    [Fact]
    public void A_follower_behind_the_compacted_log_catches_up_through_a_chunked_snapshot()
    {
        var cluster = new TestCluster(3, SmallChunks);
        int leader = cluster.WaitForLeader();
        int lagging = cluster.Ids.First(id => id != leader);
        cluster.Crash(lagging);

        for (int i = 0; i < 40; i++) cluster.Propose(leader, $"entry-{i}");
        cluster.Tick(3);
        foreach (int id in cluster.Ids.Where(id => id != lagging)) cluster.TakeSnapshot(id);
        Assert.True(cluster[leader].SnapshotIndex > 30);

        cluster.Restart(lagging); // its log ends before the leader's first remaining entry
        cluster.Tick(40);
        cluster.Commit("after-snapshot");
        cluster.WaitForConvergence();

        Assert.Equal(1, cluster.Hosts[lagging].SnapshotsInstalled);
        Assert.Equal(cluster.Hosts[leader].Applied, cluster.Hosts[lagging].Applied);
        Assert.Equal("after-snapshot", cluster.Hosts[lagging].Applied[^1]);
    }

    [Fact]
    public void Snapshot_transfer_survives_lost_chunks()
    {
        var rng = new Random(5);
        var cluster = new TestCluster(3, SmallChunks);
        int leader = cluster.WaitForLeader();
        int lagging = cluster.Ids.First(id => id != leader);
        cluster.Crash(lagging);
        for (int i = 0; i < 30; i++) cluster.Propose(leader, $"payload-number-{i}");
        cluster.Tick(3);
        cluster.TakeSnapshot(leader);

        cluster.Drop = m => m is InstallSnapshot or InstallSnapshotResponse && rng.NextDouble() < 0.3;
        cluster.Restart(lagging);
        cluster.Tick(300);
        cluster.Drop = null;
        cluster.WaitForConvergence();
        Assert.Equal(cluster.Hosts[leader].Applied, cluster.Hosts[lagging].Applied);
    }

    [Fact]
    public void Nodes_restart_from_snapshot_plus_remaining_log()
    {
        var cluster = new TestCluster(3);
        for (int i = 0; i < 10; i++) cluster.Commit($"a{i}");
        cluster.WaitForConvergence();
        foreach (int id in cluster.Ids) cluster.TakeSnapshot(id);
        for (int i = 0; i < 5; i++) cluster.Commit($"b{i}");
        cluster.WaitForConvergence();

        var before = cluster.Hosts[1].Applied.ToList();
        foreach (int id in cluster.Ids) cluster.Crash(id);
        foreach (int id in cluster.Ids) cluster.Restart(id);
        cluster.Commit("c");
        cluster.WaitForConvergence();
        Assert.All(cluster.Ids, id => Assert.Equal([.. before, "c"], cluster.Hosts[id].Applied));
    }

    [Fact]
    public void A_snapshot_matching_an_existing_entry_keeps_the_entries_after_it()
    {
        var node = Follower(Enumerable.Range(1, 10).Select(i => new LogEntry(i, 1, EntryKind.Command, [(byte)i])).ToList());
        node.Step(Chunk(index: 5, term: 1));
        var ready = node.TakeReady();
        Assert.NotNull(ready.Snapshot);
        Assert.Null(ready.EntriesFrom); // nothing to delete beyond the snapshot
        Assert.Equal(10, node.LastIndex);
        Assert.Equal(5, node.SnapshotIndex);
        Assert.Equal(5, node.CommitIndex);
    }

    [Fact]
    public void A_snapshot_that_conflicts_with_the_log_replaces_it()
    {
        var node = Follower(Enumerable.Range(1, 10).Select(i => new LogEntry(i, 1, EntryKind.Command, [(byte)i])).ToList());
        node.Step(Chunk(index: 8, term: 2));
        var ready = node.TakeReady();
        Assert.Equal(8, ready.Snapshot!.Index);
        Assert.Equal(9, ready.EntriesFrom); // host must drop stored entries 9 and 10
        Assert.Empty(ready.Entries);
        Assert.Equal(8, node.LastIndex);
    }

    [Fact]
    public void A_snapshot_older_than_the_commit_index_is_ignored()
    {
        var log = Enumerable.Range(1, 10).Select(i => new LogEntry(i, 1, EntryKind.Command, [(byte)i])).ToList();
        var node = new RaftNode(new RaftConfig { Id = 2, Members = [1, 2, 3] }, new RaftInitialState(new HardState(1, 0, 9), null, log, 9));
        node.Step(Chunk(index: 6, term: 1));
        var ready = node.TakeReady();
        Assert.Null(ready.Snapshot);
        Assert.True(Assert.IsType<InstallSnapshotResponse>(Assert.Single(ready.Messages)).Done);
        Assert.Equal(0, node.SnapshotIndex);
    }

    [Fact]
    public void Out_of_order_chunks_are_rejected_with_the_expected_offset()
    {
        var node = Follower([]);
        node.Step(new InstallSnapshot { From = 1, To = 2, Term = 1, LastIncludedIndex = 9, LastIncludedTerm = 1, Offset = 0, Data = [1, 2, 3], Done = false });
        node.Step(new InstallSnapshot { From = 1, To = 2, Term = 1, LastIncludedIndex = 9, LastIncludedTerm = 1, Offset = 10, Data = [4], Done = true });
        var replies = node.TakeReady().Messages.Cast<InstallSnapshotResponse>().ToList();
        Assert.Equal([3L, 3L], replies.Select(r => r.NextOffset));
        Assert.All(replies, r => Assert.False(r.Done));
        Assert.Equal(0, node.SnapshotIndex);
    }

    [Fact]
    public void A_leader_stops_streaming_entries_to_a_silent_follower()
    {
        var cluster = new TestCluster(3);
        int leader = cluster.WaitForLeader();
        cluster.Commit("warm-up");
        int dead = cluster.Ids.First(id => id != leader);
        Assert.Equal(ReplicationState.Replicate, cluster[leader].GetStatus().Peers.Single(p => p.Id == dead).State);

        cluster.Crash(dead);
        cluster.Tick(25); // more than one election timeout without a reply
        Assert.Equal(ReplicationState.Probe, cluster[leader].GetStatus().Peers.Single(p => p.Id == dead).State);

        // Once its entries are compacted away, the probe turns into a snapshot transfer.
        for (int i = 0; i < 10; i++) cluster.Propose(leader, $"x{i}");
        cluster.Tick(3);
        cluster.TakeSnapshot(leader);
        cluster.Tick(3);
        Assert.Equal(ReplicationState.Snapshot, cluster[leader].GetStatus().Peers.Single(p => p.Id == dead).State);
    }

    [Fact]
    public void Only_applied_entries_can_be_compacted()
    {
        var cluster = new TestCluster(1);
        cluster.Commit("x");
        var node = cluster[1];
        Assert.Throws<InvalidOperationException>(() => node.CompactLog(new Snapshot(node.AppliedIndex + 1, node.Term, [])));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    [InlineData(5)]
    [InlineData(6)]
    public void Safety_holds_under_random_faults_with_frequent_snapshots(int seed)
    {
        var rng = new Random(seed);
        var cluster = new TestCluster(5, c => c with { SnapshotChunkBytes = 32 }, seed);
        cluster.Drop = _ => rng.NextDouble() < 0.05;
        int proposed = 0;
        for (int step = 0; step < 1_500; step++)
        {
            int roll = rng.Next(100);
            if (roll < 30 && cluster.LeaderId() is int leader) cluster.Propose(leader, $"s{seed}-{proposed++}");
            else if (roll < 33)
            {
                cluster.Heal();
                var shuffled = cluster.Ids.OrderBy(_ => rng.Next()).ToArray();
                cluster.Partition(shuffled[..2], shuffled[2..]);
            }
            else if (roll < 36) cluster.Heal();
            else if (roll < 38 && cluster.Down.Count < 2) cluster.Crash(cluster.Ids[rng.Next(5)]);
            else if (roll < 41 && cluster.Down.Count > 0) cluster.Restart(cluster.Down.First());
            else if (roll < 46)
            {
                int id = cluster.Ids[rng.Next(5)];
                if (!cluster.Down.Contains(id)) cluster.TakeSnapshot(id);
            }
            cluster.Tick();
        }

        cluster.Drop = null;
        cluster.Heal();
        foreach (int id in cluster.Down.ToList()) cluster.Restart(id);
        cluster.Commit("final");
        cluster.WaitForConvergence();
        var reference = cluster.Hosts[1].Applied;
        Assert.All(cluster.Ids, id => Assert.Equal(reference, cluster.Hosts[id].Applied));
        Assert.True(cluster.Ids.Sum(id => cluster.Hosts[id].SnapshotsInstalled) > 0, "scenario never exercised InstallSnapshot");
    }

    private static RaftNode Follower(List<LogEntry> log) =>
        new(new RaftConfig { Id = 2, Members = [1, 2, 3] }, new RaftInitialState(new HardState(1, 0, 0), null, log, 0));

    private static InstallSnapshot Chunk(long index, long term) => new()
    {
        From = 1, To = 2, Term = Math.Max(term, 1), LastIncludedIndex = index, LastIncludedTerm = term,
        Offset = 0, Data = TestCluster.EncodeState(["snap"]), Done = true,
    };
}
