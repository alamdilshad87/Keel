using System.Buffers.Binary;

namespace Kv.Raft.StateMachine;

public enum KvOp : byte { Put = 1, Delete = 2 }

/// <summary>
/// A client write as stored in a Raft log entry. <see cref="ClientId"/>/<see cref="Seq"/> identify the
/// request so a retried command (after a timeout or leader change) is applied at most once;
/// <see cref="AckedSeq"/> tells the state machine which older sequence numbers it can forget
/// (Raft thesis §6.3). ClientId 0 opts out of de-duplication.
/// </summary>
public sealed record KvCommand(KvOp Op, byte[] Key, byte[]? Value, long ClientId = 0, long Seq = 0, long AckedSeq = 0)
{
    public const int MaxKeyLength = 1024;
    public const int MaxValueLength = 1024 * 1024;

    public static KvCommand Put(byte[] key, byte[] value, long clientId = 0, long seq = 0, long ackedSeq = 0) =>
        new(KvOp.Put, key, value, clientId, seq, ackedSeq);

    public static KvCommand Delete(byte[] key, long clientId = 0, long seq = 0, long ackedSeq = 0) =>
        new(KvOp.Delete, key, null, clientId, seq, ackedSeq);

    /// <summary>User keys are 1..1024 bytes and may not start with 0x00 (reserved for internal metadata).</summary>
    public static void ValidateKey(ReadOnlySpan<byte> key)
    {
        if (key.IsEmpty) throw new ArgumentException("Key must not be empty.");
        if (key.Length > MaxKeyLength) throw new ArgumentException($"Key exceeds {MaxKeyLength} bytes.");
        if (key[0] == 0) throw new ArgumentException("Keys starting with a 0x00 byte are reserved.");
    }

    public static void ValidateValue(ReadOnlySpan<byte> value)
    {
        if (value.Length > MaxValueLength) throw new ArgumentException($"Value exceeds {MaxValueLength} bytes.");
    }

    // Layout: [u8 op][i64 clientId][i64 seq][i64 ackedSeq][i32 klen][key]([i32 vlen][value] for puts)
    public byte[] Encode()
    {
        int size = 1 + 8 * 3 + 4 + Key.Length + (Op == KvOp.Put ? 4 + Value!.Length : 0);
        var buffer = new byte[size];
        var span = buffer.AsSpan();
        span[0] = (byte)Op;
        BinaryPrimitives.WriteInt64LittleEndian(span[1..], ClientId);
        BinaryPrimitives.WriteInt64LittleEndian(span[9..], Seq);
        BinaryPrimitives.WriteInt64LittleEndian(span[17..], AckedSeq);
        BinaryPrimitives.WriteInt32LittleEndian(span[25..], Key.Length);
        Key.CopyTo(span[29..]);
        if (Op == KvOp.Put)
        {
            int at = 29 + Key.Length;
            BinaryPrimitives.WriteInt32LittleEndian(span[at..], Value!.Length);
            Value.CopyTo(span[(at + 4)..]);
        }
        return buffer;
    }

    public static KvCommand Decode(ReadOnlySpan<byte> data)
    {
        if (data.Length < 29) throw new InvalidDataException("Command too short.");
        var op = (KvOp)data[0];
        long clientId = BinaryPrimitives.ReadInt64LittleEndian(data[1..]);
        long seq = BinaryPrimitives.ReadInt64LittleEndian(data[9..]);
        long acked = BinaryPrimitives.ReadInt64LittleEndian(data[17..]);
        int klen = BinaryPrimitives.ReadInt32LittleEndian(data[25..]);
        if (klen < 0 || 29 + klen > data.Length) throw new InvalidDataException("Bad key length.");
        byte[] key = data.Slice(29, klen).ToArray();
        switch (op)
        {
            case KvOp.Put:
                int at = 29 + klen;
                if (at + 4 > data.Length) throw new InvalidDataException("Missing value.");
                int vlen = BinaryPrimitives.ReadInt32LittleEndian(data[at..]);
                if (vlen < 0 || at + 4 + vlen != data.Length) throw new InvalidDataException("Bad value length.");
                return new KvCommand(op, key, data.Slice(at + 4, vlen).ToArray(), clientId, seq, acked);
            case KvOp.Delete:
                if (29 + klen != data.Length) throw new InvalidDataException("Trailing bytes.");
                return new KvCommand(op, key, null, clientId, seq, acked);
            default:
                throw new InvalidDataException($"Unknown op {(byte)op}.");
        }
    }
}
