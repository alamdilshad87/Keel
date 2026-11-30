namespace Kv.Raft.StateMachine;

/// <summary>
/// Volatile state machine used by the in-process simulator and the browser visualizer. The durable
/// node uses an LSM-backed implementation with the same semantics.
/// </summary>
public sealed class InMemoryKvStateMachine : IKvStateMachine
{
    private readonly SortedDictionary<byte[], byte[]> _data = new(ByteArrayComparer.Instance);
    private readonly ClientSessions _sessions = new();

    public long AppliedIndex { get; private set; }

    public int ApproximateKeyCount => _data.Count;

    public bool NeedsRestore => false;

    public IReadOnlyDictionary<byte[], byte[]> Data => _data;

    public void Apply(LogEntry entry)
    {
        if (entry.Index != AppliedIndex + 1) throw new InvalidOperationException($"apply gap: {entry.Index} after {AppliedIndex}");
        AppliedIndex = entry.Index;
        if (entry.Kind != EntryKind.Command) return;

        var command = KvCommand.Decode(entry.Data);
        if (!_sessions.TryBegin(command, out _)) return; // duplicate of an already-applied retry
        if (command.Op == KvOp.Put) _data[command.Key] = command.Value!;
        else _data.Remove(command.Key);
    }

    public byte[]? Get(ReadOnlySpan<byte> key) => _data.TryGetValue(key.ToArray(), out var value) ? value : null;

    public byte[] CreateSnapshot() => KvSnapshotCodec.Encode(_sessions, _data);

    public void Restore(Snapshot snapshot)
    {
        var (sessions, data) = KvSnapshotCodec.Decode(snapshot.Data);
        _data.Clear();
        foreach (var (k, v) in data) _data[k] = v;
        _sessions.Clear();
        foreach (var (id, s) in sessions.All) _sessions.Set(id, s);
        AppliedIndex = snapshot.Index;
    }
}

public sealed class ByteArrayComparer : IComparer<byte[]>, IEqualityComparer<byte[]>
{
    public static readonly ByteArrayComparer Instance = new();

    public int Compare(byte[]? x, byte[]? y) => x.AsSpan().SequenceCompareTo(y);

    public bool Equals(byte[]? x, byte[]? y) => x.AsSpan().SequenceEqual(y);

    public int GetHashCode(byte[] obj)
    {
        var hash = new HashCode();
        hash.AddBytes(obj);
        return hash.ToHashCode();
    }
}
