using System.Buffers.Binary;

namespace Kv.Raft.StateMachine;

/// <summary>
/// Snapshot format shared by every state machine implementation:
/// <c>[u32 magic][i32 sessions]{[i64 client][i32 len][session]}*{[i32 klen][key][i32 vlen][value]}*</c>
/// </summary>
public static class KvSnapshotCodec
{
    private const uint Magic = 0x4B56_534E; // "KVSN"

    public static byte[] Encode(ClientSessions sessions, IEnumerable<KeyValuePair<byte[], byte[]>> data)
    {
        using var stream = new MemoryStream();
        Span<byte> header = stackalloc byte[12];
        BinaryPrimitives.WriteUInt32LittleEndian(header, Magic);
        BinaryPrimitives.WriteInt32LittleEndian(header[4..], sessions.Count);
        stream.Write(header[..8]);
        foreach (var (clientId, session) in sessions.All)
        {
            byte[] encoded = ClientSessions.EncodeSession(session);
            BinaryPrimitives.WriteInt64LittleEndian(header, clientId);
            BinaryPrimitives.WriteInt32LittleEndian(header[8..], encoded.Length);
            stream.Write(header);
            stream.Write(encoded);
        }
        foreach (var (key, value) in data)
        {
            BinaryPrimitives.WriteInt32LittleEndian(header, key.Length);
            stream.Write(header[..4]);
            stream.Write(key);
            BinaryPrimitives.WriteInt32LittleEndian(header, value.Length);
            stream.Write(header[..4]);
            stream.Write(value);
        }
        return stream.ToArray();
    }

    public static (ClientSessions Sessions, List<KeyValuePair<byte[], byte[]>> Data) Decode(ReadOnlySpan<byte> snapshot)
    {
        var sessions = new ClientSessions();
        var data = new List<KeyValuePair<byte[], byte[]>>();
        if (snapshot.IsEmpty) return (sessions, data); // the empty snapshot of a brand-new cluster
        if (snapshot.Length < 8 || BinaryPrimitives.ReadUInt32LittleEndian(snapshot) != Magic)
            throw new InvalidDataException("Not a KV snapshot.");

        int count = BinaryPrimitives.ReadInt32LittleEndian(snapshot[4..]);
        int at = 8;
        for (int i = 0; i < count; i++)
        {
            long clientId = BinaryPrimitives.ReadInt64LittleEndian(snapshot[at..]);
            int len = BinaryPrimitives.ReadInt32LittleEndian(snapshot[(at + 8)..]);
            at += 12;
            sessions.Set(clientId, ClientSessions.DecodeSession(snapshot.Slice(at, len)));
            at += len;
        }
        while (at < snapshot.Length)
        {
            int klen = BinaryPrimitives.ReadInt32LittleEndian(snapshot[at..]);
            byte[] key = snapshot.Slice(at + 4, klen).ToArray();
            at += 4 + klen;
            int vlen = BinaryPrimitives.ReadInt32LittleEndian(snapshot[at..]);
            byte[] value = snapshot.Slice(at + 4, vlen).ToArray();
            at += 4 + vlen;
            data.Add(new(key, value));
        }
        return (sessions, data);
    }
}
