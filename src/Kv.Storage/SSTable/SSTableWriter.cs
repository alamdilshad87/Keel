using System.Buffers;
using System.Buffers.Binary;
using System.IO.Hashing;
using Kv.Storage.Format;

namespace Kv.Storage.SSTable;

/// <summary>
/// Writes a sorted run of entries to an immutable SSTable. Output goes to <c>path.tmp</c> and is
/// fsynced and renamed into place by <see cref="Finish"/>, so a crash never leaves a half-written
/// table under its real name.
/// </summary>
internal sealed class SSTableWriter : IDisposable
{
    private readonly string _path;
    private readonly string _tempPath;
    private readonly FileStream _stream;
    private readonly int _blockSize;
    private readonly int _bloomBitsPerKey;
    private readonly ArrayBufferWriter<byte> _block = new(8 * 1024);
    private readonly List<(byte[] LastKey, TableFormat.Handle Handle)> _index = [];
    private readonly List<ulong> _keyHashes = [];

    private byte[]? _firstKey;
    private byte[]? _lastKey;
    private long _offset;
    private bool _finished;

    public long EntryCount { get; private set; }

    /// <summary>Bytes written so far (used to split compaction output).</summary>
    public long EstimatedSize => _offset + _block.WrittenCount;

    public SSTableWriter(string path, int blockSize, int bloomBitsPerKey)
    {
        _path = path;
        _tempPath = path + ".tmp";
        _blockSize = blockSize;
        _bloomBitsPerKey = bloomBitsPerKey;
        _stream = new FileStream(_tempPath, FileMode.Create, FileAccess.Write, FileShare.None, bufferSize: 64 * 1024);
    }

    /// <summary>Appends an entry. Keys must arrive in strictly increasing order.</summary>
    public void Add(KvEntry entry)
    {
        if (_lastKey is not null && entry.Key.AsSpan().SequenceCompareTo(_lastKey) <= 0)
            throw new InvalidOperationException("SSTable keys must be strictly increasing.");

        int size = TableFormat.EntrySize(entry);
        TableFormat.WriteEntry(_block.GetSpan(size), entry);
        _block.Advance(size);

        _firstKey ??= entry.Key;
        _lastKey = entry.Key;
        _keyHashes.Add(BloomFilter.Hash(entry.Key));
        EntryCount++;

        if (_block.WrittenCount >= _blockSize) FlushBlock();
    }

    /// <summary>Writes index, bloom, meta and footer, fsyncs, and atomically renames the file into place.</summary>
    public void Finish()
    {
        if (EntryCount == 0) throw new InvalidOperationException("Cannot write an empty SSTable.");
        FlushBlock();

        var bloom = WriteSection(BloomFilter.Build(_keyHashes, _bloomBitsPerKey));
        var index = WriteSection(EncodeIndex());
        var meta = WriteSection(EncodeMeta());

        Span<byte> footer = stackalloc byte[TableFormat.FooterSize];
        new TableFormat.Footer(index, bloom, meta).Write(footer);
        _stream.Write(footer);

        _stream.Flush(flushToDisk: true);
        _stream.Dispose();
        File.Move(_tempPath, _path, overwrite: true);
        _finished = true;
    }

    private void FlushBlock()
    {
        if (_block.WrittenCount == 0) return;
        var handle = WriteSection(_block.WrittenSpan);
        _index.Add((_lastKey!, handle));
        _block.ResetWrittenCount();
    }

    private TableFormat.Handle WriteSection(ReadOnlySpan<byte> body)
    {
        Span<byte> crc = stackalloc byte[TableFormat.CrcSize];
        BinaryPrimitives.WriteUInt32LittleEndian(crc, Crc32.HashToUInt32(body));
        _stream.Write(body);
        _stream.Write(crc);
        var handle = new TableFormat.Handle(_offset, body.Length + TableFormat.CrcSize);
        _offset += handle.Length;
        return handle;
    }

    private byte[] EncodeIndex()
    {
        int size = VarInt.Size((uint)_index.Count);
        foreach (var (key, _) in _index) size += VarInt.LengthPrefixedSize(key.Length) + 12;
        var buffer = new byte[size];
        int offset = VarInt.Write(buffer, (uint)_index.Count);
        foreach (var (key, handle) in _index)
        {
            offset += VarInt.WriteLengthPrefixed(buffer.AsSpan(offset), key);
            BinaryPrimitives.WriteInt64LittleEndian(buffer.AsSpan(offset), handle.Offset);
            BinaryPrimitives.WriteInt32LittleEndian(buffer.AsSpan(offset + 8), handle.Length);
            offset += 12;
        }
        return buffer;
    }

    private byte[] EncodeMeta()
    {
        var buffer = new byte[VarInt.LengthPrefixedSize(_firstKey!.Length) + VarInt.LengthPrefixedSize(_lastKey!.Length) + 8];
        int offset = VarInt.WriteLengthPrefixed(buffer, _firstKey);
        offset += VarInt.WriteLengthPrefixed(buffer.AsSpan(offset), _lastKey);
        BinaryPrimitives.WriteInt64LittleEndian(buffer.AsSpan(offset), EntryCount);
        return buffer;
    }

    public void Dispose()
    {
        if (_finished) return;
        _stream.Dispose();
        try { File.Delete(_tempPath); } catch (IOException) { /* best effort; cleaned up on next open */ }
    }
}
