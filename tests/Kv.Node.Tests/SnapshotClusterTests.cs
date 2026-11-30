using System.Text;

namespace Kv.Node.Tests;

/// <summary>Phase 4 end to end: log compaction on real nodes and InstallSnapshot over gRPC.</summary>
public class SnapshotClusterTests
{
    [Fact]
    public async Task A_follower_that_missed_compacted_entries_is_rebuilt_from_a_snapshot()
    {
        // Small threshold and chunks so a few hundred writes produce several snapshots and a multi-chunk transfer.
        await using var cluster = await NodeCluster.StartAsync(3, o =>
        {
            o.SnapshotThreshold = 50;
            o.SnapshotChunkBytes = 4 * 1024;
        });
        int leader = await cluster.WaitForLeaderAsync();
        int lagging = cluster.Ids.First(id => id != leader);
        await cluster.StopNodeAsync(lagging);

        string payload = new('x', 200);
        using var client = cluster.Client(leader);
        for (int i = 0; i < 300; i++) await client.PutAsync($"key-{i:D3}", $"{i}-{payload}");
        await client.DeleteAsync("key-000");

        leader = await cluster.WaitForLeaderAsync();
        var leaderStatus = cluster.Status(leader);
        Assert.True(leaderStatus.SnapshotsTaken >= 1, "leader never snapshotted");
        Assert.True(leaderStatus.Raft.SnapshotIndex > 200, $"log not compacted (snapshot index {leaderStatus.Raft.SnapshotIndex})");
        Assert.True(leaderStatus.Raft.LastIndex - leaderStatus.Raft.SnapshotIndex <= 60, "log should stay bounded by the threshold");

        await cluster.StartNodeAsync(lagging);
        await cluster.WaitUntilAsync(
            () => cluster.Status(lagging).Raft.AppliedIndex >= cluster.Status(leader).Raft.CommitIndex,
            "lagging follower to catch up", TimeSpan.FromSeconds(20));

        var status = cluster.Status(lagging);
        Assert.True(status.SnapshotsInstalled >= 1, "follower caught up without a snapshot; the test did not exercise InstallSnapshot");
        Assert.Equal(299, status.Keys);
        var host = cluster.Host(lagging);
        Assert.Null(host.ReadLocal(Encoding.UTF8.GetBytes("key-000")));
        Assert.StartsWith("150-", Encoding.UTF8.GetString(host.ReadLocal(Encoding.UTF8.GetBytes("key-150"))!));

        // The rebuilt follower restarts from its own snapshot file + log, and the cluster keeps working.
        await cluster.StopNodeAsync(lagging);
        await cluster.StartNodeAsync(lagging);
        await client.PutAsync("after", "restart");
        await cluster.WaitUntilAsync(() => cluster.Host(lagging).ReadLocal("after"u8.ToArray()) is not null, "follower to apply new write");
        Assert.Equal(299 + 1, cluster.Status(lagging).Keys);
    }

    [Fact]
    public async Task A_compacted_leader_restarts_and_serves_all_data()
    {
        await using var cluster = await NodeCluster.StartAsync(3, o => o.SnapshotThreshold = 40);
        using var client = cluster.Client();
        for (int i = 0; i < 150; i++) await client.PutAsync($"k{i}", $"v{i}");

        foreach (int id in cluster.Ids) await cluster.StopNodeAsync(id);
        foreach (int id in cluster.Ids) await cluster.StartNodeAsync(id);
        int leader = await cluster.WaitForLeaderAsync();
        Assert.True(cluster.Status(leader).Raft.SnapshotIndex > 0);

        using var after = cluster.Client();
        for (int i = 0; i < 150; i += 7) Assert.Equal($"v{i}", await after.GetAsync($"k{i}"));
    }
}
