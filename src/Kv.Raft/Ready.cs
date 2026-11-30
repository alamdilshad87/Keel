namespace Kv.Raft;

/// <summary>
/// Everything the node produced since the last <see cref="RaftNode.TakeReady"/>. The host must handle it
/// in this order:
/// <list type="number">
/// <item>Persist: install <see cref="Snapshot"/> (if any), delete stored entries at or after
/// <see cref="EntriesFrom"/> and append <see cref="Entries"/>, write <see cref="HardState"/>. fsync.</item>
/// <item>Send <see cref="Messages"/> (only now: a vote or an ack must not leave before it is durable).</item>
/// <item>Apply <see cref="CommittedEntries"/> to the state machine, in order.</item>
/// <item>Answer reads in <see cref="ReadStates"/> once the applied index reaches each one's index;
/// fail the ones in <see cref="DroppedReads"/>.</item>
/// </list>
/// </summary>
public sealed class Ready
{
    public HardState? HardState { get; init; }

    /// <summary>A snapshot received from the leader: restore the state machine from it and persist it.</summary>
    public Snapshot? Snapshot { get; init; }

    /// <summary>When set, stored log entries with index ≥ this are stale and must be deleted before appending <see cref="Entries"/>.</summary>
    public long? EntriesFrom { get; init; }

    public IReadOnlyList<LogEntry> Entries { get; init; } = [];

    public IReadOnlyList<RaftMessage> Messages { get; init; } = [];

    public IReadOnlyList<LogEntry> CommittedEntries { get; init; } = [];

    public IReadOnlyList<ReadState> ReadStates { get; init; } = [];

    /// <summary>Read requests that can't complete here (leadership lost); the client should retry.</summary>
    public IReadOnlyList<long> DroppedReads { get; init; } = [];

    public bool MustPersist => HardState is not null || Snapshot is not null || EntriesFrom is not null;
}

public enum ReplicationState
{
    /// <summary>Finding where the follower's log matches; one message in flight at a time.</summary>
    Probe,
    /// <summary>Logs match; entries are streamed optimistically.</summary>
    Replicate,
    /// <summary>The follower needs entries the leader already compacted; a snapshot is being sent.</summary>
    Snapshot,
}

public sealed record PeerStatus(int Id, long Match, long Next, ReplicationState State, bool RecentActive);

public sealed record RaftStatus(
    int Id,
    Role Role,
    long Term,
    int VotedFor,
    int LeaderId,
    long CommitIndex,
    long AppliedIndex,
    long LastIndex,
    long LastTerm,
    long SnapshotIndex,
    IReadOnlyList<PeerStatus> Peers);
