using System.Buffers.Binary;
using Kv.Raft;
using Kv.Raft.StateMachine;
using Kv.Storage;
using Kv.Storage.Lsm;

namespace Kv.Node.Storage;

/// <summary>
/// The replicated KV map, stored in its own LSM store. User keys are stored as-is (they never start
/// with 0x00); internal metadata lives under 0x00-prefixed keys:
/// <c>\0a</c> applied index, <c>\0s{client}</c> client sessions, <c>\0r</c> "restore in progress".
/// Each applied entry is one atomic batch (data change + session + applied index), so after a crash
/// the store is exactly "everything up to AppliedIndex" and Raft re-applies from there. The WAL is not
/// fsynced per write: anything lost on power failure is re-applied from the (fsynced) Raft log.
/// </summary>
internal sealed class LsmKvStateMachine : IKvStateMachine, IDisposable
{
    private static readonly byte[] AppliedKey = [0, (byte)'a'];
    private static readonly byte[] RestoringKey = [0, (byte)'r'];
    private static readonly byte[] SessionPrefix = [0, (byte)'s'];
    private static readonly byte[] FirstUserKey = [1];

    private readonly LsmStore _store;
    private readonly ClientSessions _sessions = new();
    private int _keyCount;

    public long AppliedIndex { get; private set; }

    /// <summary>True if a crash interrupted <see cref="Restore"/>: the data is unusable until restored again.</summary>
    public bool NeedsRestore { get; }

    public int ApproximateKeyCount => Volatile.Read(ref _keyCount);

    public LsmKvStateMachine(string directory)
    {
        _store = LsmStore.Open(new StoreOptions { Directory = directory, SyncWrites = false });
        NeedsRestore = _store.TryGet(RestoringKey, out _);
        if (_store.TryGet(AppliedKey, out var applied)) AppliedIndex = BinaryPrimitives.ReadInt64LittleEndian(applied);
        foreach (var (key, value) in _store.Scan(SessionPrefix, [0, (byte)'s' + 1]))
            _sessions.Set(BinaryPrimitives.ReadInt64BigEndian(key.AsSpan(2)), ClientSessions.DecodeSession(value));
        _keyCount = _store.Scan(FirstUserKey).Count();
    }

    public void Apply(LogEntry entry)
    {
        if (entry.Index != AppliedIndex + 1) throw new InvalidOperationException($"apply gap: {entry.Index} after {AppliedIndex}");
        var batch = new WriteBatch();
        if (entry.Kind == EntryKind.Command)
        {
            var command = KvCommand.Decode(entry.Data);
            bool fresh = _sessions.TryBegin(command, out var session);
            if (fresh)
            {
                bool existed = _store.TryGet(command.Key, out _);
                if (command.Op == KvOp.Put)
                {
                    batch.Put(command.Key, command.Value!);
                    if (!existed) Interlocked.Increment(ref _keyCount);
                }
                else
                {
                    batch.Delete(command.Key);
                    if (existed) Interlocked.Decrement(ref _keyCount);
                }
            }
            if (session is not null) batch.Put(SessionKey(command.ClientId), ClientSessions.EncodeSession(session));
        }
        batch.Put(AppliedKey, EncodeLong(entry.Index));
        _store.Write(batch);
        AppliedIndex = entry.Index;
    }

    public byte[]? Get(ReadOnlySpan<byte> key) => _store.TryGet(key, out var value) ? value : null;

    public byte[] CreateSnapshot() => KvSnapshotCodec.Encode(_sessions, _store.Scan(FirstUserKey));

    public void Restore(Snapshot snapshot)
    {
        var (sessions, data) = KvSnapshotCodec.Decode(snapshot.Data);
        _store.Put(RestoringKey, []); // if we crash before the end, the next start restores again

        var batch = new WriteBatch();
        foreach (var (key, _) in _store.Scan(SessionPrefix, [0, (byte)'s' + 1]).Concat(_store.Scan(FirstUserKey)))
        {
            batch.Delete(key);
            FlushIfLarge(batch);
        }
        foreach (var (key, value) in data)
        {
            batch.Put(key, value);
            FlushIfLarge(batch);
        }
        _sessions.Clear();
        foreach (var (clientId, session) in sessions.All)
        {
            _sessions.Set(clientId, session);
            batch.Put(SessionKey(clientId), ClientSessions.EncodeSession(session));
            FlushIfLarge(batch);
        }
        batch.Put(AppliedKey, EncodeLong(snapshot.Index));
        batch.Delete(RestoringKey);
        _store.Write(batch);

        AppliedIndex = snapshot.Index;
        Volatile.Write(ref _keyCount, data.Count);
    }

    private void FlushIfLarge(WriteBatch batch)
    {
        if (batch.Count < 1_000) return;
        _store.Write(batch);
        batch.Clear();
    }

    private static byte[] SessionKey(long clientId)
    {
        var key = new byte[10];
        SessionPrefix.CopyTo(key, 0);
        BinaryPrimitives.WriteInt64BigEndian(key.AsSpan(2), clientId);
        return key;
    }

    private static byte[] EncodeLong(long value)
    {
        var b = new byte[8];
        BinaryPrimitives.WriteInt64LittleEndian(b, value);
        return b;
    }

    public void Dispose() => _store.Dispose();
}
