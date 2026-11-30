using System.Text;
using Kv.Node.Storage;
using Kv.Raft;
using Kv.Raft.StateMachine;

namespace Kv.Node.Tests;

public class StorageTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "keel-node-unit", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch (IOException) { }
    }

    private static LogEntry E(long index, long term, string data = "") => new(index, term, EntryKind.Command, Encoding.UTF8.GetBytes(data));

    private static LogEntry Cmd(long index, KvCommand command) => new(index, 1, EntryKind.Command, command.Encode());

    private static byte[] B(string s) => Encoding.UTF8.GetBytes(s);

    [Fact]
    public void Raft_storage_round_trips_hard_state_and_log_and_applies_truncation()
    {
        string dir = Path.Combine(_dir, "raft");
        using (var storage = new RaftStorage(dir))
        {
            storage.Load(0);
            storage.Save(new Ready { HardState = new HardState(2, 3, 1), EntriesFrom = 1, Entries = [E(1, 1, "a"), E(2, 1, "b"), E(3, 2, "c")] });
            // A new leader overwrote index 3 onward.
            storage.Save(new Ready { HardState = new HardState(3, 0, 2), EntriesFrom = 3, Entries = [E(3, 3, "x")] });
        }
        using (var storage = new RaftStorage(dir))
        {
            var state = storage.Load(appliedIndex: 2);
            Assert.Equal(new HardState(3, 0, 2), state.HardState);
            Assert.Equal(["a", "b", "x"], state.Entries.Select(e => Encoding.UTF8.GetString(e.Data)));
            Assert.Equal([1L, 1, 3], state.Entries.Select(e => e.Term));
            Assert.Equal(2, state.AppliedIndex);
        }
    }

    [Fact]
    public void Raft_storage_drops_entries_covered_by_a_snapshot()
    {
        string dir = Path.Combine(_dir, "raft");
        using (var storage = new RaftStorage(dir))
        {
            storage.Load(0);
            storage.Save(new Ready { EntriesFrom = 1, Entries = Enumerable.Range(1, 10).Select(i => E(i, 1, $"e{i}")).ToList() });
            storage.SaveLocalSnapshot(new Snapshot(6, 1, B("state@6")));
        }
        using (var storage = new RaftStorage(dir))
        {
            var state = storage.Load(0);
            Assert.Equal(6, state.Snapshot!.Index);
            Assert.Equal("state@6", Encoding.UTF8.GetString(state.Snapshot.Data));
            Assert.Equal([7L, 8, 9, 10], state.Entries.Select(e => e.Index));
        }
    }

    [Fact]
    public void Raft_storage_installs_a_leader_snapshot_that_replaces_the_whole_log()
    {
        string dir = Path.Combine(_dir, "raft");
        using (var storage = new RaftStorage(dir))
        {
            storage.Load(0);
            storage.Save(new Ready { EntriesFrom = 1, Entries = [E(1, 1), E(2, 1), E(3, 1)] });
            storage.Save(new Ready { Snapshot = new Snapshot(50, 4, B("s")), EntriesFrom = 51, HardState = new HardState(4, 0, 50) });
        }
        using var reopened = new RaftStorage(dir);
        var state = reopened.Load(0);
        Assert.Empty(state.Entries);
        Assert.Equal(50, state.Snapshot!.Index);
    }

    [Fact]
    public void State_machine_applies_writes_durably()
    {
        string dir = Path.Combine(_dir, "sm");
        using (var sm = new LsmKvStateMachine(dir))
        {
            sm.Apply(Cmd(1, KvCommand.Put(B("a"), B("1"))));
            sm.Apply(Cmd(2, KvCommand.Put(B("b"), B("2"))));
            sm.Apply(LogEntry.NoOp(3, 2));
            sm.Apply(Cmd(4, KvCommand.Delete(B("a"))));
            Assert.Throws<InvalidOperationException>(() => sm.Apply(Cmd(6, KvCommand.Put(B("gap"), B("x")))));
        }
        using (var sm = new LsmKvStateMachine(dir))
        {
            Assert.Equal(4, sm.AppliedIndex);
            Assert.Null(sm.Get(B("a")));
            Assert.Equal(B("2"), sm.Get(B("b")));
            Assert.Equal(1, sm.ApproximateKeyCount);
        }
    }

    [Fact]
    public void A_retried_write_is_applied_only_once()
    {
        using var sm = new LsmKvStateMachine(Path.Combine(_dir, "sm"));
        sm.Apply(Cmd(1, KvCommand.Put(B("x"), B("first"), clientId: 7, seq: 1)));
        sm.Apply(Cmd(2, KvCommand.Put(B("x"), B("second"), clientId: 7, seq: 2)));
        sm.Apply(Cmd(3, KvCommand.Put(B("x"), B("first"), clientId: 7, seq: 1))); // late retry of seq 1
        Assert.Equal(B("second"), sm.Get(B("x")));
        Assert.Equal(3, sm.AppliedIndex); // the duplicate still advances the applied index

        sm.Apply(Cmd(4, KvCommand.Put(B("x"), B("other-client"), clientId: 8, seq: 1)));
        Assert.Equal(B("other-client"), sm.Get(B("x")));
    }

    [Fact]
    public void Deduplication_survives_a_restart_and_a_snapshot_transfer()
    {
        string dir = Path.Combine(_dir, "sm");
        byte[] snapshot;
        using (var sm = new LsmKvStateMachine(dir))
        {
            sm.Apply(Cmd(1, KvCommand.Put(B("k"), B("v1"), clientId: 5, seq: 1)));
            sm.Apply(Cmd(2, KvCommand.Put(B("k"), B("v2"), clientId: 5, seq: 2, ackedSeq: 0)));
        }
        using (var sm = new LsmKvStateMachine(dir))
        {
            sm.Apply(Cmd(3, KvCommand.Put(B("k"), B("v1"), clientId: 5, seq: 1)));
            Assert.Equal(B("v2"), sm.Get(B("k")));
            snapshot = sm.CreateSnapshot();
        }

        using var follower = new LsmKvStateMachine(Path.Combine(_dir, "follower"));
        follower.Apply(Cmd(1, KvCommand.Put(B("junk"), B("x"))));
        follower.Restore(new Snapshot(3, 1, snapshot));
        Assert.Equal(3, follower.AppliedIndex);
        Assert.Null(follower.Get(B("junk")));
        Assert.Equal(B("v2"), follower.Get(B("k")));
        follower.Apply(Cmd(4, KvCommand.Put(B("k"), B("v1"), clientId: 5, seq: 1)));
        Assert.Equal(B("v2"), follower.Get(B("k")));
    }

    [Fact]
    public void Acked_sequence_numbers_are_forgotten()
    {
        var sessions = new ClientSessions();
        for (long seq = 1; seq <= 100; seq++) Assert.True(sessions.TryBegin(KvCommand.Delete(B("k"), 9, seq, ackedSeq: seq - 1), out _));
        var session = sessions.All.Single().Session;
        Assert.Equal(99, session.Acked);
        Assert.Equal([100L], session.Applied);
        Assert.False(sessions.TryBegin(KvCommand.Delete(B("k"), 9, 42, ackedSeq: 0), out _));
    }

    [Fact]
    public void In_memory_and_lsm_state_machines_produce_interchangeable_snapshots()
    {
        var mem = new InMemoryKvStateMachine();
        for (int i = 1; i <= 50; i++) mem.Apply(Cmd(i, KvCommand.Put(B($"k{i % 10}"), B($"v{i}"), clientId: 3, seq: i)));
        using var lsm = new LsmKvStateMachine(Path.Combine(_dir, "sm"));
        lsm.Restore(new Snapshot(50, 1, mem.CreateSnapshot()));
        for (int k = 0; k < 10; k++) Assert.Equal(mem.Get(B($"k{k}")), lsm.Get(B($"k{k}")));
        Assert.Equal(mem.CreateSnapshot(), lsm.CreateSnapshot());
    }

    [Theory]
    [InlineData("")]
    [InlineData("\0internal")]
    public void Reserved_or_empty_keys_are_rejected(string key)
    {
        Assert.Throws<ArgumentException>(() => KvCommand.ValidateKey(B(key)));
    }

    [Fact]
    public void Commands_round_trip_through_their_encoding()
    {
        var put = KvCommand.Put(B("key"), B("value"), 1, 2, 3);
        var del = KvCommand.Delete(B("key"), 4, 5, 6);
        var p = KvCommand.Decode(put.Encode());
        Assert.Equal((KvOp.Put, "key", "value", 1L, 2L, 3L), (p.Op, Encoding.UTF8.GetString(p.Key), Encoding.UTF8.GetString(p.Value!), p.ClientId, p.Seq, p.AckedSeq));
        var decoded = KvCommand.Decode(del.Encode());
        Assert.Equal((KvOp.Delete, 4L, 5L, 6L), (decoded.Op, decoded.ClientId, decoded.Seq, decoded.AckedSeq));
        Assert.Throws<InvalidDataException>(() => KvCommand.Decode(put.Encode()[..^1]));
    }
}
