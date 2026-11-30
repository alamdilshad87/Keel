namespace Kv.Raft.StateMachine;

/// <summary>The replicated key-value map that committed log entries are applied to.</summary>
public interface IKvStateMachine
{
    /// <summary>Index of the last log entry reflected in this state (durable for persistent implementations).</summary>
    long AppliedIndex { get; }

    /// <summary>Applies one committed entry. Entries must arrive in index order with no gaps.</summary>
    void Apply(LogEntry entry);

    byte[]? Get(ReadOnlySpan<byte> key);

    int ApproximateKeyCount { get; }

    /// <summary>True if a crash interrupted a <see cref="Restore"/>, leaving the data unusable until restored again.</summary>
    bool NeedsRestore { get; }

    /// <summary>Serializes the full state (data + client sessions) as of <see cref="AppliedIndex"/>.</summary>
    byte[] CreateSnapshot();

    /// <summary>Replaces the full state with a snapshot received from the leader.</summary>
    void Restore(Snapshot snapshot);
}
