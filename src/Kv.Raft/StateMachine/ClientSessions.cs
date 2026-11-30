using System.Buffers.Binary;

namespace Kv.Raft.StateMachine;

/// <summary>
/// Per-client record of which request sequence numbers were already applied, so retries are no-ops.
/// Clients may have several requests in flight; each command carries the client's highest
/// sequence number below which every request has been answered, which bounds the set kept here.
/// </summary>
public sealed class ClientSessions
{
    public sealed class Session
    {
        public long Acked { get; set; }
        public SortedSet<long> Applied { get; } = [];
    }

    private readonly SortedDictionary<long, Session> _sessions = [];

    public int Count => _sessions.Count;

    /// <summary>
    /// Returns false when the command is a duplicate that must be skipped; otherwise records it as
    /// applied. Either way the session's low-water mark advances.
    /// </summary>
    public bool TryBegin(KvCommand command, out Session? touched)
    {
        touched = null;
        if (command.ClientId == 0) return true;
        if (!_sessions.TryGetValue(command.ClientId, out var session))
        {
            session = new Session();
            _sessions[command.ClientId] = session;
        }
        touched = session;
        if (command.AckedSeq > session.Acked)
        {
            session.Acked = command.AckedSeq;
            session.Applied.RemoveWhere(s => s <= session.Acked);
        }
        if (command.Seq <= session.Acked || session.Applied.Contains(command.Seq)) return false;
        session.Applied.Add(command.Seq);
        return true;
    }

    public IEnumerable<(long ClientId, Session Session)> All => _sessions.Select(kv => (kv.Key, kv.Value));

    public void Clear() => _sessions.Clear();

    public void Set(long clientId, Session session) => _sessions[clientId] = session;

    // Encoding of one session: [i64 acked][i32 count][i64 seq]*
    public static byte[] EncodeSession(Session session)
    {
        var buffer = new byte[12 + 8 * session.Applied.Count];
        BinaryPrimitives.WriteInt64LittleEndian(buffer, session.Acked);
        BinaryPrimitives.WriteInt32LittleEndian(buffer.AsSpan(8), session.Applied.Count);
        int at = 12;
        foreach (long seq in session.Applied)
        {
            BinaryPrimitives.WriteInt64LittleEndian(buffer.AsSpan(at), seq);
            at += 8;
        }
        return buffer;
    }

    public static Session DecodeSession(ReadOnlySpan<byte> data)
    {
        if (data.Length < 12) throw new InvalidDataException("Session too short.");
        var session = new Session { Acked = BinaryPrimitives.ReadInt64LittleEndian(data) };
        int count = BinaryPrimitives.ReadInt32LittleEndian(data[8..]);
        if (count < 0 || data.Length != 12 + 8L * count) throw new InvalidDataException("Bad session length.");
        for (int i = 0; i < count; i++) session.Applied.Add(BinaryPrimitives.ReadInt64LittleEndian(data[(12 + 8 * i)..]));
        return session;
    }
}
