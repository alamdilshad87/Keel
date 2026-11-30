using System.Buffers.Binary;
using Kv.Storage.Format;

namespace Kv.Storage;

/// <summary>A group of puts and deletes applied atomically. It is also the unit of one WAL record.</summary>
public sealed class WriteBatch
{
    private const byte KindPut = 0;
    private const byte KindDelete = 1;

    private readonly List<(byte[] Key, byte[]? Value)> _ops = [];
    private int _encodedSize = sizeof(uint);

    public int Count => _ops.Count;

    /// <summary>Operations in order; a null value is a delete.</summary>
    internal IReadOnlyList<(byte[] Key, byte[]? Value)> Operations => _ops;

    internal int EncodedSize => _encodedSize;

    public WriteBatch Put(ReadOnlySpan<byte> key, ReadOnlySpan<byte> value)
    {
        Limits.ValidateKey(key);
        Limits.ValidateValue(value);
        Add(key.ToArray(), value.ToArray());
        return this;
    }

    public WriteBatch Delete(ReadOnlySpan<byte> key)
    {
        Limits.ValidateKey(key);
        Add(key.ToArray(), null);
        return this;
    }

    public void Clear()
    {
        _ops.Clear();
        _encodedSize = sizeof(uint);
    }

    private void Add(byte[] key, byte[]? value)
    {
        int size = 1 + VarInt.LengthPrefixedSize(key.Length);
        if (value is not null) size += VarInt.LengthPrefixedSize(value.Length);
        if ((long)_encodedSize + size > Limits.MaxWalRecordLength)
            throw new InvalidOperationException("Write batch is too large.");
        _ops.Add((key, value));
        _encodedSize += size;
    }

    /// <summary>Layout: [u32 count] then per op [u8 kind][varint klen][key]([varint vlen][value] for puts).</summary>
    internal void Encode(Span<byte> destination)
    {
        BinaryPrimitives.WriteUInt32LittleEndian(destination, (uint)_ops.Count);
        int offset = sizeof(uint);
        foreach (var (key, value) in _ops)
        {
            destination[offset++] = value is null ? KindDelete : KindPut;
            offset += VarInt.WriteLengthPrefixed(destination[offset..], key);
            if (value is not null) offset += VarInt.WriteLengthPrefixed(destination[offset..], value);
        }
    }

    internal static WriteBatch Decode(ReadOnlySpan<byte> source)
    {
        if (source.Length < sizeof(uint)) throw new InvalidDataException("Batch header truncated.");
        uint count = BinaryPrimitives.ReadUInt32LittleEndian(source);
        int offset = sizeof(uint);
        var batch = new WriteBatch();
        for (uint i = 0; i < count; i++)
        {
            if (offset >= source.Length) throw new InvalidDataException("Batch truncated.");
            byte kind = source[offset++];
            byte[] key = VarInt.ReadLengthPrefixed(source, ref offset).ToArray();
            switch (kind)
            {
                case KindPut:
                    batch.Add(key, VarInt.ReadLengthPrefixed(source, ref offset).ToArray());
                    break;
                case KindDelete:
                    batch.Add(key, null);
                    break;
                default:
                    throw new InvalidDataException($"Unknown batch op kind {kind}.");
            }
        }
        if (offset != source.Length) throw new InvalidDataException("Trailing bytes after batch.");
        return batch;
    }
}
