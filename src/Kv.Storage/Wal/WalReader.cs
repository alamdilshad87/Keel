using System.Buffers;
using System.IO.Hashing;
using System.IO.Pipelines;

namespace Kv.Storage.Wal;

internal readonly record struct WalReplayResult(int Records, long ValidBytes, bool TornTail);

/// <summary>
/// Streams WAL records through a <see cref="PipeReader"/> and hands each decoded batch to a callback.
/// Replay stops at the first incomplete or corrupt record: that is a torn write from a crash, and
/// nothing after it can have been acknowledged.
/// </summary>
internal static class WalReader
{
    public static async Task<WalReplayResult> ReplayAsync(string path, Action<WriteBatch> apply, CancellationToken ct = default)
    {
        await using var stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite,
            bufferSize: 0, FileOptions.SequentialScan | FileOptions.Asynchronous);
        var reader = PipeReader.Create(stream, new StreamPipeReaderOptions(bufferSize: 64 * 1024, leaveOpen: true));

        int records = 0;
        long validBytes = 0;
        bool torn = false;
        try
        {
            while (true)
            {
                ReadResult result = await reader.ReadAsync(ct).ConfigureAwait(false);
                ReadOnlySequence<byte> buffer = result.Buffer;

                ParseStatus status;
                while ((status = TryParseRecord(ref buffer, out var batch, out int consumed)) == ParseStatus.Ok)
                {
                    apply(batch!);
                    records++;
                    validBytes += consumed;
                }

                if (status == ParseStatus.Corrupt)
                {
                    torn = true;
                    break;
                }

                reader.AdvanceTo(buffer.Start, buffer.End);
                if (result.IsCompleted)
                {
                    torn = !buffer.IsEmpty; // a partial record at the end of the file
                    break;
                }
            }
        }
        finally
        {
            await reader.CompleteAsync().ConfigureAwait(false);
        }

        return new WalReplayResult(records, validBytes, torn);
    }

    private enum ParseStatus { Ok, NeedMoreData, Corrupt }

    private static ParseStatus TryParseRecord(ref ReadOnlySequence<byte> buffer, out WriteBatch? batch, out int consumed)
    {
        batch = null;
        consumed = 0;
        var seq = new SequenceReader<byte>(buffer);
        if (!seq.TryReadLittleEndian(out int length) || !seq.TryReadLittleEndian(out int crc))
            return ParseStatus.NeedMoreData;
        if (length < sizeof(uint) || length > Limits.MaxWalRecordLength)
            return ParseStatus.Corrupt;
        if (seq.Remaining < length)
            return ParseStatus.NeedMoreData;

        ReadOnlySequence<byte> payloadSeq = buffer.Slice(WalWriter.HeaderSize, length);
        byte[]? rented = null;
        try
        {
            ReadOnlySpan<byte> payload;
            if (payloadSeq.IsSingleSegment)
            {
                payload = payloadSeq.FirstSpan;
            }
            else
            {
                rented = ArrayPool<byte>.Shared.Rent(length);
                payloadSeq.CopyTo(rented);
                payload = rented.AsSpan(0, length);
            }

            if (Crc32.HashToUInt32(payload) != (uint)crc)
                return ParseStatus.Corrupt;

            try
            {
                batch = WriteBatch.Decode(payload);
            }
            catch (Exception ex) when (ex is InvalidDataException or ArgumentException or InvalidOperationException or OverflowException)
            {
                return ParseStatus.Corrupt;
            }
        }
        finally
        {
            if (rented is not null) ArrayPool<byte>.Shared.Return(rented);
        }

        consumed = WalWriter.HeaderSize + length;
        buffer = buffer.Slice(consumed);
        return ParseStatus.Ok;
    }
}
