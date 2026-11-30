using System.Buffers.Binary;
using Kv.Raft;
using Kv.Raft.Server;
using Kv.Storage;
using Kv.Storage.Lsm;

namespace Kv.Node.Storage;

/// <summary>
/// Durable Raft state on top of the Phase 1 LSM engine (with fsync on every write):
/// <list type="bullet">
/// <item><c>"h"</c> → hard state (term, vote, commit)</item>
/// <item><c>"l" + big-endian index</c> → log entry (big-endian so keys sort by index)</item>
/// <item><c>snapshot.bin</c> → the latest snapshot (separate file)</item>
/// </list>
/// Each <see cref="Ready"/> is persisted as one atomic write batch, so a crash never leaves a vote
/// without its term or half of a truncate-and-append.
/// </summary>
internal sealed class RaftStorage : IRaftStorage, IDisposable
{
    private static readonly byte[] HardStateKey = "h"u8.ToArray();
    private const byte LogPrefix = (byte)'l';

    private readonly LsmStore _store;
    private readonly string _snapshotPath;
    private long _firstIndex = 1; // first entry stored (snapshot index + 1)
    private long _lastIndex;      // last entry stored (or the snapshot index when none)

    public Snapshot? Snapshot { get; private set; }

    public RaftStorage(string directory)
    {
        Directory.CreateDirectory(directory);
        _store = LsmStore.Open(new StoreOptions { Directory = Path.Combine(directory, "log"), SyncWrites = true });
        _snapshotPath = Path.Combine(directory, "snapshot.bin");
    }

    /// <summary>Reads back everything a restarting node needs.</summary>
    public RaftInitialState Load(long appliedIndex)
    {
        Snapshot = SnapshotFile.Load(_snapshotPath);
        var hs = _store.TryGet(HardStateKey, out var hsBytes) ? DecodeHardState(hsBytes) : default;

        long snapIndex = Snapshot?.Index ?? 0;
        var entries = new List<LogEntry>();
        foreach (var (key, value) in _store.Scan(LogKey(snapIndex + 1), [LogPrefix + 1]))
        {
            var entry = DecodeEntry(BinaryPrimitives.ReadInt64BigEndian(key.AsSpan(1)), value);
            if (entries.Count > 0 && entry.Index != entries[^1].Index + 1) break; // never expected; stop at a gap
            entries.Add(entry);
        }

        _firstIndex = snapIndex + 1;
        _lastIndex = entries.Count > 0 ? entries[^1].Index : snapIndex;
        return new RaftInitialState(hs, Snapshot, entries, appliedIndex);
    }

    /// <summary>Persists the durable parts of a Ready (step 1 of the host's Ready handling).</summary>
    public void Save(Ready ready)
    {
        var batch = new WriteBatch();
        if (ready.Snapshot is { } snapshot)
        {
            SnapshotFile.Save(_snapshotPath, snapshot);
            Snapshot = snapshot;
            for (long i = _firstIndex; i <= Math.Min(_lastIndex, snapshot.Index); i++) batch.Delete(LogKey(i));
            _firstIndex = snapshot.Index + 1;
            _lastIndex = Math.Max(_lastIndex, snapshot.Index);
        }

        if (ready.EntriesFrom is long from)
        {
            for (long i = Math.Max(from, _firstIndex); i <= _lastIndex; i++) batch.Delete(LogKey(i));
            foreach (var e in ready.Entries) batch.Put(LogKey(e.Index), EncodeEntry(e));
            _lastIndex = ready.Entries.Count > 0 ? ready.Entries[^1].Index : Math.Max(from - 1, _firstIndex - 1);
        }

        if (ready.HardState is { } hs) batch.Put(HardStateKey, EncodeHardState(hs));
        if (batch.Count > 0) _store.Write(batch);
    }

    /// <summary>Stores a snapshot this node took itself, then drops the log entries it covers.</summary>
    public void SaveLocalSnapshot(Snapshot snapshot)
    {
        SnapshotFile.Save(_snapshotPath, snapshot);
        Snapshot = snapshot;
        var batch = new WriteBatch();
        for (long i = _firstIndex; i <= Math.Min(_lastIndex, snapshot.Index); i++) batch.Delete(LogKey(i));
        _firstIndex = snapshot.Index + 1;
        if (batch.Count > 0) _store.Write(batch);
    }

    public long FirstIndex => _firstIndex;
    public long LastIndex => _lastIndex;

    private static byte[] LogKey(long index)
    {
        var key = new byte[9];
        key[0] = LogPrefix;
        BinaryPrimitives.WriteInt64BigEndian(key.AsSpan(1), index);
        return key;
    }

    private static byte[] EncodeEntry(LogEntry e)
    {
        var buffer = new byte[9 + e.Data.Length];
        BinaryPrimitives.WriteInt64LittleEndian(buffer, e.Term);
        buffer[8] = (byte)e.Kind;
        e.Data.CopyTo(buffer, 9);
        return buffer;
    }

    private static LogEntry DecodeEntry(long index, byte[] value) =>
        new(index, BinaryPrimitives.ReadInt64LittleEndian(value), (EntryKind)value[8], value.AsSpan(9).ToArray());

    private static byte[] EncodeHardState(HardState hs)
    {
        var buffer = new byte[24];
        BinaryPrimitives.WriteInt64LittleEndian(buffer, hs.Term);
        BinaryPrimitives.WriteInt64LittleEndian(buffer.AsSpan(8), hs.VotedFor);
        BinaryPrimitives.WriteInt64LittleEndian(buffer.AsSpan(16), hs.Commit);
        return buffer;
    }

    private static HardState DecodeHardState(byte[] b) =>
        new(BinaryPrimitives.ReadInt64LittleEndian(b), (int)BinaryPrimitives.ReadInt64LittleEndian(b.AsSpan(8)), BinaryPrimitives.ReadInt64LittleEndian(b.AsSpan(16)));

    public void Dispose() => _store.Dispose();
}
