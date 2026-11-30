namespace Kv.Raft.Tests;

public class ReadIndexTests
{
    [Fact]
    public void A_read_is_released_after_a_quorum_confirms_leadership_at_the_current_commit_index()
    {
        var cluster = new TestCluster(3);
        cluster.Commit("a");
        int leader = cluster.WaitForLeader();
        long commit = cluster[leader].CommitIndex;

        Assert.True(cluster[leader].RequestRead(42));
        cluster.Settle();
        var read = Assert.Single(cluster.Hosts[leader].Reads);
        Assert.Equal(new ReadState(42, commit), read);
    }

    [Fact]
    public void Followers_refuse_reads()
    {
        var cluster = new TestCluster(3);
        int leader = cluster.WaitForLeader();
        Assert.False(cluster[cluster.Ids.First(id => id != leader)].RequestRead(1));
    }

    [Fact]
    public void An_isolated_leader_never_confirms_a_read_and_drops_it_when_it_steps_down()
    {
        // This is the stale-read hazard ReadIndex exists for: the old leader may not know a newer
        // leader has already committed writes.
        var cluster = new TestCluster(5);
        int leader = cluster.WaitForLeader();
        cluster.Isolate(leader);
        Assert.True(cluster[leader].RequestRead(7));
        cluster.Tick(5);
        Assert.Empty(cluster.Hosts[leader].Reads);

        cluster.Tick(25);
        Assert.NotEqual(Role.Leader, cluster[leader].Role);
        Assert.Contains(7L, cluster.Hosts[leader].DroppedReads);
        Assert.Empty(cluster.Hosts[leader].Reads);
    }

    [Fact]
    public void A_new_leader_waits_for_its_noop_to_commit_before_serving_reads()
    {
        var node = new RaftNode(new RaftConfig { Id = 1, Members = [1, 2, 3], PreVote = false, CheckQuorum = false });
        while (node.Role != Role.Candidate) node.Tick();
        node.Step(new RequestVoteResponse { From = 2, To = 1, Term = 1, Granted = true });
        Assert.Equal(Role.Leader, node.Role);
        node.TakeReady();

        node.RequestRead(1);
        // A follower acks a heartbeat but hasn't stored the no-op yet: still nothing committed this term.
        node.Step(new AppendEntriesResponse { From = 2, To = 1, Term = 1, Success = true, MatchIndex = 0, ReadSeq = 0 });
        Assert.Empty(node.TakeReady().ReadStates);

        node.Step(new AppendEntriesResponse { From = 2, To = 1, Term = 1, Success = true, MatchIndex = 1 });
        var ready = node.TakeReady(); // commit advanced → read round started
        var heartbeat = ready.Messages.OfType<AppendEntries>().First(m => m.ReadSeq > 0);
        node.Step(new AppendEntriesResponse { From = 2, To = 1, Term = 1, Success = true, MatchIndex = 1, ReadSeq = heartbeat.ReadSeq });
        Assert.Equal(new ReadState(1, 1), Assert.Single(node.TakeReady().ReadStates));
    }
}
