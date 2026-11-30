using System.Buffers.Binary;
using System.IO.Hashing;
using Kv.Raft;

namespace Kv.Node.Storage;

/// <summary>
/// The latest snapshot on disk: <c>[u64 magic][i64 index][i64 term][u32 crc32(data)][data]</c>.
/// Written to a temp file, fsynced, then renamed over the old one.
/// </summary>
internal static class SnapshotFile
{
    private const ulong Magic = 0x5241_4654_534E_4150; // "RAFTSNAP"
    private const int HeaderSize = 28;

    public static void Save(string path, Snapshot snapshot)
    {
        string temp = path + ".tmp";
        Span<byte> header = stackalloc byte[HeaderSize];
        BinaryPrimitives.WriteUInt64LittleEndian(header, Magic);
        BinaryPrimitives.WriteInt64LittleEndian(header[8..], snapshot.Index);
        BinaryPrimitives.WriteInt64LittleEndian(header[16..], snapshot.Term);
        BinaryPrimitives.WriteUInt32LittleEndian(header[24..], Crc32.HashToUInt32(snapshot.Data));
        using (var stream = new FileStream(temp, FileMode.Create, FileAccess.Write, FileShare.None, 64 * 1024))
        {
            stream.Write(header);
            stream.Write(snapshot.Data);
            stream.Flush(flushToDisk: true);
        }
        File.Move(temp, path, overwrite: true);
    }

    public static Snapshot? Load(string path)
    {
        if (!File.Exists(path)) return null;
        byte[] bytes = File.ReadAllBytes(path);
        if (bytes.Length < HeaderSize || BinaryPrimitives.ReadUInt64LittleEndian(bytes) != Magic)
            throw new InvalidDataException($"{path} is not a snapshot file.");
        var data = bytes.AsSpan(HeaderSize);
        if (Crc32.HashToUInt32(data) != BinaryPrimitives.ReadUInt32LittleEndian(bytes.AsSpan(24)))
            throw new InvalidDataException($"{path} failed its checksum.");
        return new Snapshot(
            BinaryPrimitives.ReadInt64LittleEndian(bytes.AsSpan(8)),
            BinaryPrimitives.ReadInt64LittleEndian(bytes.AsSpan(16)),
            data.ToArray());
    }
}
