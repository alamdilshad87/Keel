using System.Buffers;
using System.Buffers.Binary;
using System.IO.Hashing;

namespace Kv.Storage.Wal;

/// <summary>
/// Append-only write-ahead log. Each record is <c>[u32 payloadLength][u32 crc32(payload)][payload]</c>,
/// where the payload is one encoded <see cref="WriteBatch"/>. A record is acknowledged only after
/// it reaches the OS (and the disk, when <c>sync</c> is on).
/// </summary>
internal sealed class WalWriter : IDisposable
{
    public const int HeaderSize = 8;

    private readonly FileStream _stream;
    private readonly bool _sync;

    public long FileNumber { get; }

    public long Length => _stream.Length;

    public WalWriter(string path, long fileNumber, bool sync)
    {
        FileNumber = fileNumber;
        _sync = sync;
        // bufferSize 0: every Write goes straight to the OS, so an acknowledged record survives a process kill.
        _stream = new FileStream(path, FileMode.CreateNew, FileAccess.Write, FileShare.Read, bufferSize: 0);
    }

    public void Append(WriteBatch batch)
    {
        int payloadLength = batch.EncodedSize;
        int total = HeaderSize + payloadLength;
        byte[] rented = ArrayPool<byte>.Shared.Rent(total);
        try
        {
            Span<byte> record = rented.AsSpan(0, total);
            Span<byte> payload = record[HeaderSize..];
            batch.Encode(payload);
            BinaryPrimitives.WriteUInt32LittleEndian(record, (uint)payloadLength);
            BinaryPrimitives.WriteUInt32LittleEndian(record[4..], Crc32.HashToUInt32(payload));
            _stream.Write(record);
            if (_sync) _stream.Flush(flushToDisk: true);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
    }

    public void Dispose() => _stream.Dispose();
}
