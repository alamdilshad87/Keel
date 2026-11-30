using System.Buffers.Binary;
using System.IO.Hashing;
using Kv.Storage.Format;
using Microsoft.Win32.SafeHandles;

namespace Kv.Storage.SSTable;

/// <summary>
/// On-disk SSTable layout:
/// <code>
/// [data block 0][crc] ... [data block N][crc]
/// [bloom filter][crc]
/// [index: varint count, then per block (varint klen, lastKey, u64 offset, u32 length)][crc]
/// [meta: smallest key, largest key, u64 entryCount][crc]
/// [footer: 48 bytes, fixed]
/// </code>
/// A data block entry is <c>[varint klen][key][u8 kind]([varint vlen][value] when kind = put)</c>.
/// Every section ends with a CRC32 of its contents, so corruption is detected on read.
/// </summary>
internal static class TableFormat
{
    public const ulong Magic = 0x5241_4654_4B56_5354; // "RAFTKVST"
    public const uint Version = 1;
    public const int FooterSize = 48;
    public const int CrcSize = 4;

    public const byte KindPut = 0;
    public const byte KindDelete = 1;

    public readonly record struct Handle(long Offset, int Length);

    public readonly record struct Footer(Handle Index, Handle Bloom, Handle Meta)
    {
        public void Write(Span<byte> dst)
        {
            BinaryPrimitives.WriteInt64LittleEndian(dst, Index.Offset);
            BinaryPrimitives.WriteInt32LittleEndian(dst[8..], Index.Length);
            BinaryPrimitives.WriteInt64LittleEndian(dst[12..], Bloom.Offset);
            BinaryPrimitives.WriteInt32LittleEndian(dst[20..], Bloom.Length);
            BinaryPrimitives.WriteInt64LittleEndian(dst[24..], Meta.Offset);
            BinaryPrimitives.WriteInt32LittleEndian(dst[32..], Meta.Length);
            BinaryPrimitives.WriteUInt32LittleEndian(dst[36..], Version);
            BinaryPrimitives.WriteUInt64LittleEndian(dst[40..], Magic);
        }

        public static Footer Read(ReadOnlySpan<byte> src)
        {
            if (BinaryPrimitives.ReadUInt64LittleEndian(src[40..]) != Magic)
                throw new InvalidDataException("Not an SSTable (bad magic).");
            if (BinaryPrimitives.ReadUInt32LittleEndian(src[36..]) != Version)
                throw new InvalidDataException("Unsupported SSTable version.");
            return new Footer(
                new Handle(BinaryPrimitives.ReadInt64LittleEndian(src), BinaryPrimitives.ReadInt32LittleEndian(src[8..])),
                new Handle(BinaryPrimitives.ReadInt64LittleEndian(src[12..]), BinaryPrimitives.ReadInt32LittleEndian(src[20..])),
                new Handle(BinaryPrimitives.ReadInt64LittleEndian(src[24..]), BinaryPrimitives.ReadInt32LittleEndian(src[32..])));
        }
    }

    /// <summary>Reads a section and verifies its trailing CRC. Returns the bytes without the CRC.</summary>
    public static void ReadChecked(SafeFileHandle file, Handle handle, Span<byte> destination)
    {
        if (handle.Length < CrcSize || destination.Length != handle.Length)
            throw new InvalidDataException("Bad section length.");
        ReadExactly(file, destination, handle.Offset);
        var body = destination[..^CrcSize];
        uint expected = BinaryPrimitives.ReadUInt32LittleEndian(destination[^CrcSize..]);
        if (Crc32.HashToUInt32(body) != expected)
            throw new InvalidDataException($"SSTable checksum mismatch at offset {handle.Offset}.");
    }

    public static void ReadExactly(SafeFileHandle file, Span<byte> destination, long offset)
    {
        while (!destination.IsEmpty)
        {
            int n = RandomAccess.Read(file, destination, offset);
            if (n == 0) throw new InvalidDataException("Unexpected end of SSTable file.");
            destination = destination[n..];
            offset += n;
        }
    }

    public static int EntrySize(KvEntry entry) =>
        VarInt.LengthPrefixedSize(entry.Key.Length) + 1 +
        (entry.Value is null ? 0 : VarInt.LengthPrefixedSize(entry.Value.Length));

    public static int WriteEntry(Span<byte> dst, KvEntry entry)
    {
        int n = VarInt.WriteLengthPrefixed(dst, entry.Key);
        if (entry.Value is null)
        {
            dst[n++] = KindDelete;
        }
        else
        {
            dst[n++] = KindPut;
            n += VarInt.WriteLengthPrefixed(dst[n..], entry.Value);
        }
        return n;
    }

    /// <summary>Parses one entry at <paramref name="offset"/>; key/value are slices of the block.</summary>
    public static void ReadEntry(ReadOnlySpan<byte> block, ref int offset,
        out ReadOnlySpan<byte> key, out ReadOnlySpan<byte> value, out bool tombstone)
    {
        key = VarInt.ReadLengthPrefixed(block, ref offset);
        if (offset >= block.Length) throw new InvalidDataException("Truncated block entry.");
        byte kind = block[offset++];
        switch (kind)
        {
            case KindPut:
                value = VarInt.ReadLengthPrefixed(block, ref offset);
                tombstone = false;
                break;
            case KindDelete:
                value = default;
                tombstone = true;
                break;
            default:
                throw new InvalidDataException($"Unknown entry kind {kind}.");
        }
    }
}
