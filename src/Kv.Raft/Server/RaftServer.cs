using Kv.Raft.StateMachine;

namespace Kv.Raft.Server;

public abstract record WriteOutcome
{
    public sealed record Committed(long Index) : WriteOutcome;
    public sealed record NotLeader(int LeaderId) : WriteOutcome;
}

public abstract record ReadOutcome
{
    public sealed record Value(byte[]? Data) : ReadOutcome;
    public sealed record NotLeader(int LeaderId) : ReadOutcome;
}

/// <summary>Durable home of a node's Raft state (term, vote, log, latest snapshot).</summary>
public interface IRaftStorage
{
    RaftInitialState Load(long appliedIndex);

    /// <summary>Step 1 of Ready handling: persist the snapshot, entries and hard state (atomically, durably).</summary>
    void Save(Ready ready);

    /// <summary>Persists a snapshot this node took and drops the log entries it covers.</summary>
    void SaveLocalSnapshot(Snapshot snapshot);
}

/// <summary>
/// Everything a KV node does around its <see cref="RaftNode"/>, minus the I/O plumbing: it persists and
/// sends each Ready in the right order, applies committed entries, completes client writes and
/// ReadIndex reads, and takes snapshots to bound the log. Single-threaded by contract: the caller
/// serializes every call (the real node runs it on one event loop; the simulator on its scheduler).
/// The gRPC node and the deterministic simulator both run this same code.
/// </summary>
public sealed class RaftServer
{
    private readonly IRaftStorage _storage;
    private readonly IKvStateMachine _stateMachine;
    private readonly Action<IReadOnlyList<RaftMessage>> _send;
    private readonly long _snapshotThreshold;
    private readonly Action<string>? _log;
    private readonly Dictionary<long, (long Term, Action<WriteOutcome> Done)> _pendingWrites = [];
    private readonly Dictionary<long, (byte[] Key, Action<ReadOutcome> Done)> _pendingReads = [];
    private readonly List<(ReadState State, byte[] Key, Action<ReadOutcome> Done)> _readsAwaitingApply = [];
    private long _nextReadId;

    public RaftNode Node { get; }
    public long SnapshotsTaken { get; private set; }
    public long SnapshotsInstalled { get; private set; }
    public IKvStateMachine StateMachine => _stateMachine;

    public RaftServer(
        RaftConfig config,
        IRaftStorage storage,
        IKvStateMachine stateMachine,
        Action<IReadOnlyList<RaftMessage>> send,
        long snapshotThreshold,
        Action<string>? log = null)
    {
        _storage = storage;
        _stateMachine = stateMachine;
        _send = send;
        _snapshotThreshold = snapshotThreshold;
        _log = log;

        var initial = storage.Load(stateMachine.AppliedIndex);
        // The state machine must be at least as new as the snapshot that replaced the log before it.
        if (initial.Snapshot is { } snap && (stateMachine.NeedsRestore || stateMachine.AppliedIndex < snap.Index))
        {
            _log?.Invoke($"restoring state machine from snapshot at index {snap.Index}");
            stateMachine.Restore(snap);
            initial = initial with { AppliedIndex = snap.Index };
        }
        Node = new RaftNode(config, initial);
    }

    // ---------------------------------------------------------------- inputs (call ProcessReady afterwards)

    public void Tick() => Node.Tick();

    public void Receive(RaftMessage message) => Node.Step(message);

    /// <summary>Proposes a write. <paramref name="done"/> runs once it is applied, or when this node can no longer vouch for it.</summary>
    public void Write(KvCommand command, Action<WriteOutcome> done)
    {
        switch (Node.Propose(command.Encode()))
        {
            case ProposeResult.Accepted a:
                _pendingWrites[a.Index] = (a.Term, done);
                break;
            case ProposeResult.NotLeader n:
                done(new WriteOutcome.NotLeader(n.LeaderId));
                break;
        }
    }

    /// <summary>Linearizable read via ReadIndex (leader only).</summary>
    public void Read(byte[] key, Action<ReadOutcome> done)
    {
        long id = ++_nextReadId;
        if (Node.RequestRead(id)) _pendingReads[id] = (key, done);
        else done(new ReadOutcome.NotLeader(Node.LeaderId));
    }

    /// <summary>This node's local, possibly stale, value.</summary>
    public byte[]? ReadLocal(byte[] key) => _stateMachine.Get(key);

    // ---------------------------------------------------------------- Ready handling

    public void ProcessReady()
    {
        while (Node.HasReady)
        {
            var ready = Node.TakeReady();

            // 1. Durable first: votes, terms and log entries must be on disk before anyone hears about them.
            if (ready.MustPersist) _storage.Save(ready);

            // 2. Then talk.
            if (ready.Messages.Count > 0) _send(ready.Messages);

            // 3. Apply.
            if (ready.Snapshot is { } snapshot)
            {
                _stateMachine.Restore(snapshot);
                SnapshotsInstalled++;
                _log?.Invoke($"installed snapshot at index {snapshot.Index} from leader");
                FailPendingWritesUpTo(snapshot.Index);
            }
            foreach (var entry in ready.CommittedEntries)
            {
                _stateMachine.Apply(entry);
                if (_pendingWrites.Remove(entry.Index, out var pending))
                {
                    // Same index but a different term means our entry was overwritten by a newer leader.
                    pending.Done(pending.Term == entry.Term
                        ? new WriteOutcome.Committed(entry.Index)
                        : new WriteOutcome.NotLeader(Node.LeaderId));
                }
            }

            // 4. Answer reads whose ReadIndex has been applied.
            foreach (var rs in ready.ReadStates)
            {
                if (_pendingReads.Remove(rs.RequestId, out var read)) _readsAwaitingApply.Add((rs, read.Key, read.Done));
            }
            foreach (long dropped in ready.DroppedReads)
            {
                if (_pendingReads.Remove(dropped, out var read)) read.Done(new ReadOutcome.NotLeader(Node.LeaderId));
            }
            ServeAppliedReads();

            MaybeSnapshot();
        }

        if (Node.Role != Role.Leader) FailAllPending();
    }

    private void ServeAppliedReads()
    {
        for (int i = 0; i < _readsAwaitingApply.Count; i++)
        {
            var (state, key, done) = _readsAwaitingApply[i];
            if (_stateMachine.AppliedIndex < state.Index) continue;
            _readsAwaitingApply.RemoveAt(i--);
            done(new ReadOutcome.Value(_stateMachine.Get(key)));
        }
    }

    /// <summary>Bounds the log: snapshot the state machine every <c>snapshotThreshold</c> applied entries.</summary>
    private void MaybeSnapshot()
    {
        long applied = _stateMachine.AppliedIndex;
        if (applied - Node.SnapshotIndex < _snapshotThreshold) return;
        var entry = Node.TryGetEntry(applied);
        if (entry is null) return;

        var snapshot = new Snapshot(applied, entry.Term, _stateMachine.CreateSnapshot());
        _storage.SaveLocalSnapshot(snapshot);
        Node.CompactLog(snapshot);
        SnapshotsTaken++;
        _log?.Invoke($"snapshot at index {applied} ({snapshot.Data.Length} bytes); log compacted");
    }

    /// <summary>
    /// Fails every request this node can no longer vouch for (it isn't leader). The client retries
    /// elsewhere; its client id/seq make a retried write safe even if the original commits after all.
    /// </summary>
    public void FailAllPending()
    {
        if (_pendingWrites.Count == 0 && _pendingReads.Count == 0 && _readsAwaitingApply.Count == 0) return;
        var writes = _pendingWrites.Values.ToList();
        var reads = _pendingReads.Values.Select(r => r.Done).Concat(_readsAwaitingApply.Select(r => r.Done)).ToList();
        _pendingWrites.Clear();
        _pendingReads.Clear();
        _readsAwaitingApply.Clear();
        foreach (var (_, done) in writes) done(new WriteOutcome.NotLeader(Node.LeaderId));
        foreach (var done in reads) done(new ReadOutcome.NotLeader(Node.LeaderId));
    }

    private void FailPendingWritesUpTo(long index)
    {
        foreach (long i in _pendingWrites.Keys.Where(i => i <= index).ToList())
        {
            _pendingWrites.Remove(i, out var p);
            p.Done(new WriteOutcome.NotLeader(Node.LeaderId));
        }
    }
}
