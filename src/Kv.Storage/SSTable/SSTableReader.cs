using System.Buffers;
using System.Buffers.Binary;
using Kv.Storage.Format;
using Kv.Storage.Memtables;
using Microsoft.Win32.SafeHandles;

namespace Kv.Storage.SSTable;

/// <summary>
/// Read side of an immutable SSTable. The index, bloom filter and key range stay in memory; data
/// blocks are read on demand with positional <see cref="RandomAccess"/> reads, so many threads can
/// read one table at once without sharing a file position.
/// <para>
/// Lifetime is reference counted: every <c>Version</c> that lists the table holds a reference. When
/// the last one goes away the handle is closed, and the file is deleted if compaction made it obsolete.
/// </para>
/// </summary>
internal sealed class SSTableReader
{
    private readonly SafeFileHandle _file;
    private readonly (byte[] LastKey, TableFormat.Handle Handle)[] _index;
    private readonly BloomFilter _bloom;
    private int _refs;
    private volatile bool _obsolete;

    public string Path { get; }
    public long FileNumber { get; }
    public long FileSize { get; }
    public long EntryCount { get; }
    public byte[] SmallestKey { get; }
    public byte[] LargestKey { get; }

    private SSTableReader(string path, long fileNumber, SafeFileHandle file, long fileSize,
        (byte[], TableFormat.Handle)[] index, BloomFilter bloom, byte[] smallest, byte[] largest, long entryCount)
    {
        Path = path;
        FileNumber = fileNumber;
        _file = file;
        FileSize = fileSize;
        _index = index;
        _bloom = bloom;
        SmallestKey = smallest;
        LargestKey = largest;
        EntryCount = entryCount;
    }

    public static SSTableReader Open(string path, long fileNumber)
    {
        // FileShare.Delete lets compaction delete the file even if a straggling handle is open.
        var file = File.OpenHandle(path, FileMode.Open, FileAccess.Read, FileShare.Read | FileShare.Delete, FileOptions.RandomAccess);
        try
        {
            long length = RandomAccess.GetLength(file);
            if (length < TableFormat.FooterSize) throw new InvalidDataException($"SSTable {path} is too short.");
            Span<byte> footerBytes = stackalloc byte[TableFormat.FooterSize];
            TableFormat.ReadExactly(file, footerBytes, length - TableFormat.FooterSize);
            var footer = TableFormat.Footer.Read(footerBytes);

            var bloom = BloomFilter.Decode(ReadSection(file, footer.Bloom));
            var index = DecodeIndex(ReadSection(file, footer.Index));
            var (smallest, largest, count) = DecodeMeta(ReadSection(file, footer.Meta));
            return new SSTableReader(path, fileNumber, file, length, index, bloom, smallest, largest, count);
        }
        catch
        {
            file.Dispose();
            throw;
        }
    }

    public bool Overlaps(ReadOnlySpan<byte> smallest, ReadOnlySpan<byte> largest) =>
        LargestKey.AsSpan().SequenceCompareTo(smallest) >= 0 && SmallestKey.AsSpan().SequenceCompareTo(largest) <= 0;

    public LookupResult Get(ReadOnlySpan<byte> key, out byte[]? value)
    {
        value = null;
        if (key.SequenceCompareTo(SmallestKey) < 0 || key.SequenceCompareTo(LargestKey) > 0) return LookupResult.NotFound;
        if (!_bloom.MayContain(key)) return LookupResult.NotFound;

        int blockIndex = FindBlock(key);
        if (blockIndex < 0) return LookupResult.NotFound;

        var handle = _index[blockIndex].Handle;
        byte[] buffer = ArrayPool<byte>.Shared.Rent(handle.Length);
        try
        {
            ReadOnlySpan<byte> block = ReadBlock(handle, buffer);
            int offset = 0;
            while (offset < block.Length)
            {
                TableFormat.ReadEntry(block, ref offset, out var k, out var v, out bool tombstone);
                int cmp = k.SequenceCompareTo(key);
                if (cmp < 0) continue;
                if (cmp > 0) break;
                if (tombstone) return LookupResult.Deleted;
                value = v.ToArray();
                return LookupResult.Found;
            }
            return LookupResult.NotFound;
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    /// <summary>All entries (including tombstones) in key order, starting at <paramref name="start"/>.</summary>
    public IEnumerable<KvEntry> Scan(byte[]? start = null)
    {
        int blockIndex = start is null ? 0 : FindBlock(start);
        if (blockIndex < 0) yield break;

        for (; blockIndex < _index.Length; blockIndex++)
        {
            // Copy entries out per block: iterators cannot hold spans across yields.
            var entries = new List<KvEntry>();
            var handle = _index[blockIndex].Handle;
            byte[] buffer = ArrayPool<byte>.Shared.Rent(handle.Length);
            try
            {
                ReadOnlySpan<byte> block = ReadBlock(handle, buffer);
                int offset = 0;
                while (offset < block.Length)
                {
                    TableFormat.ReadEntry(block, ref offset, out var k, out var v, out bool tombstone);
                    if (start is not null && k.SequenceCompareTo(start) < 0) continue;
                    entries.Add(new KvEntry(k.ToArray(), tombstone ? null : v.ToArray()));
                }
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(buffer);
            }

            foreach (var entry in entries) yield return entry;
        }
    }

    /// <summary>Index of the first block whose last key is ≥ <paramref name="key"/>, or -1.</summary>
    private int FindBlock(ReadOnlySpan<byte> key)
    {
        int lo = 0, hi = _index.Length - 1, found = -1;
        while (lo <= hi)
        {
            int mid = (lo + hi) >>> 1;
            if (_index[mid].LastKey.AsSpan().SequenceCompareTo(key) >= 0)
            {
                found = mid;
                hi = mid - 1;
            }
            else
            {
                lo = mid + 1;
            }
        }
        return found;
    }

    private ReadOnlySpan<byte> ReadBlock(TableFormat.Handle handle, byte[] buffer)
    {
        var span = buffer.AsSpan(0, handle.Length);
        TableFormat.ReadChecked(_file, handle, span);
        return span[..^TableFormat.CrcSize];
    }

    private static byte[] ReadSection(SafeFileHandle file, TableFormat.Handle handle)
    {
        var buffer = new byte[handle.Length];
        TableFormat.ReadChecked(file, handle, buffer);
        return buffer[..^TableFormat.CrcSize];
    }

    private static (byte[], TableFormat.Handle)[] DecodeIndex(ReadOnlySpan<byte> data)
    {
        int offset = 0;
        int count = checked((int)VarInt.Read(data, ref offset));
        var index = new (byte[], TableFormat.Handle)[count];
        for (int i = 0; i < count; i++)
        {
            byte[] key = VarInt.ReadLengthPrefixed(data, ref offset).ToArray();
            if (data.Length - offset < 12) throw new InvalidDataException("Truncated index entry.");
            long blockOffset = BinaryPrimitives.ReadInt64LittleEndian(data[offset..]);
            int blockLength = BinaryPrimitives.ReadInt32LittleEndian(data[(offset + 8)..]);
            offset += 12;
            index[i] = (key, new TableFormat.Handle(blockOffset, blockLength));
        }
        if (count == 0) throw new InvalidDataException("SSTable has no data blocks.");
        return index;
    }

    private static (byte[], byte[], long) DecodeMeta(ReadOnlySpan<byte> data)
    {
        int offset = 0;
        byte[] smallest = VarInt.ReadLengthPrefixed(data, ref offset).ToArray();
        byte[] largest = VarInt.ReadLengthPrefixed(data, ref offset).ToArray();
        if (data.Length - offset < 8) throw new InvalidDataException("Truncated meta block.");
        return (smallest, largest, BinaryPrimitives.ReadInt64LittleEndian(data[offset..]));
    }

    // ---- reference counting ----

    public void AddRef() => Interlocked.Increment(ref _refs);

    public void Release()
    {
        int remaining = Interlocked.Decrement(ref _refs);
        if (remaining > 0) return;
        if (remaining < 0) throw new InvalidOperationException("SSTable reference count went negative.");
        _file.Dispose();
        if (_obsolete)
        {
            try { File.Delete(Path); } catch (IOException) { /* orphan is removed on next open */ }
        }
    }

    /// <summary>Marks the file for deletion once no version references it.</summary>
    public void MarkObsolete() => _obsolete = true;

    /// <summary>Closes a table that never joined a version (e.g. open failed half way).</summary>
    public void CloseUnreferenced() => _file.Dispose();
}
