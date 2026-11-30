using System.Diagnostics.CodeAnalysis;
using Kv.Storage.Memtables;
using Kv.Storage.SSTable;
using Kv.Storage.Wal;

namespace Kv.Storage.Lsm;

/// <summary>
/// A small log-structured merge-tree.
/// <list type="bullet">
/// <item>Writes go to the WAL (fsynced) and then to the mutable memtable.</item>
/// <item>A full memtable is frozen; a background thread flushes it to a new level-0 SSTable.</item>
/// <item>When level 0 holds enough tables, the background thread merges them with the overlapping
/// level-1 tables into new, non-overlapping level-1 tables, dropping shadowed versions and tombstones.</item>
/// <item>Reads check memtable → frozen memtable → L0 (newest first) → the one L1 table covering the key,
/// with bloom filters skipping tables that can't hold the key.</item>
/// </list>
/// The MANIFEST records which tables are live and which WAL files still matter; anything else found
/// in the directory at open (a half-written table, an obsolete WAL) is leftover from a crash and is removed.
/// </summary>
public sealed class LsmStore : IKeyValueStore
{
    private readonly StoreOptions _options;
    private readonly string _dir;
    private readonly FileStream _lockFile;
    private readonly object _writeLock = new();
    private readonly object _stateLock = new();
    private readonly SemaphoreSlim _workSignal = new(0);
    private readonly CancellationTokenSource _shutdown = new();
    private readonly Thread _background;

    // Guarded by _stateLock (reads of the trio go through AcquireView).
    private Memtable _mem;
    private Memtable? _imm;
    private long _immLogLimit;
    private Version _version;
    private long _logNumber;

    // Guarded by _writeLock.
    private WalWriter _wal;

    private long _nextFileNumber;
    private volatile Exception? _backgroundError;
    private volatile Exception? _walError;
    private volatile bool _disposed;
    private TaskCompletionSource? _compactRequest;

    private long _flushes, _compactions, _bytesFlushed, _bytesCompacted;

    private LsmStore(StoreOptions options, FileStream lockFile, Version version, Memtable mem,
        WalWriter wal, long logNumber, long nextFileNumber)
    {
        _options = options;
        _dir = options.Directory;
        _lockFile = lockFile;
        _version = version;
        _mem = mem;
        _wal = wal;
        _logNumber = logNumber;
        _nextFileNumber = nextFileNumber;
        _background = new Thread(BackgroundLoop) { IsBackground = true, Name = "kv-storage-background" };
        _background.Start();
        if (version.Level0.Count >= options.Level0CompactionTrigger) _workSignal.Release();
    }

    public string Directory => _dir;

    public static LsmStore Open(StoreOptions options) => OpenAsync(options).GetAwaiter().GetResult();

    public static async Task<LsmStore> OpenAsync(StoreOptions options, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        string dir = options.Directory;
        System.IO.Directory.CreateDirectory(dir);
        FileStream lockFile = AcquireLock(dir);
        var opened = new List<SSTableReader>();
        try
        {
            var manifest = Manifest.Load(dir) ?? ManifestData.Empty;
            var live = manifest.Level0.Concat(manifest.Level1).ToHashSet();
            var wals = new List<long>();
            long maxSeen = 0;

            foreach (string path in System.IO.Directory.EnumerateFiles(dir))
            {
                if (path.EndsWith(FileNames.TempExtension, StringComparison.Ordinal))
                {
                    File.Delete(path); // interrupted SSTable or manifest write
                    continue;
                }
                if (!FileNames.TryParse(path, out long number, out string ext)) continue;
                maxSeen = Math.Max(maxSeen, number);
                if (ext == FileNames.TableExtension && !live.Contains(number))
                    File.Delete(path); // written by a flush/compaction that never reached the manifest, or already compacted away
                else if (ext == FileNames.WalExtension && number < manifest.LogNumber)
                    File.Delete(path); // already flushed
                else if (ext == FileNames.WalExtension)
                    wals.Add(number);
            }

            SSTableReader OpenTable(long n)
            {
                var t = SSTableReader.Open(FileNames.Table(dir, n), n);
                opened.Add(t);
                return t;
            }

            var level0 = manifest.Level0.Select(OpenTable).ToList();
            var level1 = manifest.Level1.Select(OpenTable).ToList();
            var version = new Version(level0, level1);
            opened.Clear(); // owned by the version now

            var mem = new Memtable();
            wals.Sort();
            foreach (long n in wals)
                await WalReader.ReplayAsync(FileNames.Wal(dir, n), mem.Apply, ct).ConfigureAwait(false);

            long next = Math.Max(manifest.NextFileNumber, maxSeen + 1);
            long walNumber = next++;
            var wal = new WalWriter(FileNames.Wal(dir, walNumber), walNumber, options.SyncWrites);
            return new LsmStore(options, lockFile, version, mem, wal, manifest.LogNumber, next);
        }
        catch
        {
            foreach (var t in opened) t.CloseUnreferenced();
            lockFile.Dispose();
            throw;
        }
    }

    private static FileStream AcquireLock(string dir)
    {
        try
        {
            return new FileStream(FileNames.Lock(dir), FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None);
        }
        catch (IOException ex)
        {
            throw new InvalidOperationException($"Store directory '{dir}' is already open in another store instance or process.", ex);
        }
    }

    // ------------------------------------------------------------------ writes

    public void Put(ReadOnlySpan<byte> key, ReadOnlySpan<byte> value) => Write(new WriteBatch().Put(key, value));

    public void Delete(ReadOnlySpan<byte> key) => Write(new WriteBatch().Delete(key));

    public void Write(WriteBatch batch)
    {
        ArgumentNullException.ThrowIfNull(batch);
        if (batch.Count == 0) return;
        lock (_writeLock)
        {
            ThrowIfUnusable();
            MakeRoomForWrite(force: false);
            try
            {
                _wal.Append(batch);
            }
            catch (Exception ex)
            {
                // The log may now end in a partial record; anything appended after it would be lost on
                // replay, so refuse further writes instead of acknowledging them.
                _walError = ex;
                throw;
            }
            _mem.Apply(batch);
        }
    }

    /// <summary>Freezes the memtable (if it's full, or always when forced) and switches to a new WAL. Caller holds _writeLock.</summary>
    private void MakeRoomForWrite(bool force)
    {
        if (force ? _mem.IsEmpty : _mem.ApproximateBytes < _options.MemtableSizeBytes) return;

        lock (_stateLock)
        {
            // Back-pressure: only one frozen memtable at a time.
            while (_imm is not null)
            {
                ThrowIfUnusable();
                Monitor.Wait(_stateLock);
            }
        }

        long walNumber = NewFileNumber();
        var newWal = new WalWriter(FileNames.Wal(_dir, walNumber), walNumber, _options.SyncWrites);
        _wal.Dispose();
        _wal = newWal;
        lock (_stateLock)
        {
            _imm = _mem;
            _immLogLimit = walNumber; // once _imm is on disk, every WAL before this one is garbage
            _mem = new Memtable();
        }
        _workSignal.Release();
    }

    /// <summary>Forces the memtable to disk and waits for the flush to finish.</summary>
    public void Flush()
    {
        lock (_writeLock)
        {
            ThrowIfUnusable();
            MakeRoomForWrite(force: true);
        }
        lock (_stateLock)
        {
            while (_imm is not null)
            {
                ThrowIfUnusable();
                Monitor.Wait(_stateLock);
            }
        }
    }

    /// <summary>Flushes, then compacts all of level 0 into level 1 and waits for it.</summary>
    public void Compact()
    {
        Flush();
        var request = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Volatile.Write(ref _compactRequest, request);
        _workSignal.Release();
        if (_backgroundError is { } error) request.TrySetException(error); // worker already gone
        request.Task.GetAwaiter().GetResult();
    }

    // ------------------------------------------------------------------ reads

    public bool TryGet(ReadOnlySpan<byte> key, [NotNullWhen(true)] out byte[]? value)
    {
        ThrowIfDisposed();
        Limits.ValidateKey(key);
        var (mem, imm, version) = AcquireView();
        try
        {
            if (Resolve(mem.Get(key, out value), out bool found)) return found;
            if (imm is not null && Resolve(imm.Get(key, out value), out found)) return found;
            foreach (var table in version.Level0)
            {
                if (Resolve(table.Get(key, out value), out found)) return found;
            }
            var l1 = version.FindLevel1(key);
            if (l1 is not null && Resolve(l1.Get(key, out value), out found)) return found;
            value = null;
            return false;
        }
        finally
        {
            version.Release();
        }

        static bool Resolve(LookupResult result, out bool found)
        {
            found = result == LookupResult.Found;
            return result != LookupResult.NotFound;
        }
    }

    public IEnumerable<KeyValuePair<byte[], byte[]>> Scan(byte[]? startInclusive = null, byte[]? endExclusive = null)
    {
        ThrowIfDisposed();
        return ScanCore(startInclusive, endExclusive);
    }

    private IEnumerable<KeyValuePair<byte[], byte[]>> ScanCore(byte[]? start, byte[]? end)
    {
        var (mem, imm, version) = AcquireView();
        try
        {
            var sources = new List<IEnumerable<KvEntry>> { mem.Scan(start) };
            if (imm is not null) sources.Add(imm.Scan(start));
            foreach (var table in version.Level0) sources.Add(table.Scan(start));
            sources.Add(version.ScanLevel1(start));

            foreach (var entry in MergingIterator.Merge(sources, dropTombstones: true))
            {
                if (end is not null && entry.Key.AsSpan().SequenceCompareTo(end) >= 0) yield break;
                yield return new KeyValuePair<byte[], byte[]>(entry.Key, entry.Value!);
            }
        }
        finally
        {
            version.Release();
        }
    }

    private (Memtable Mem, Memtable? Imm, Version Version) AcquireView()
    {
        lock (_stateLock)
        {
            _version.AddRef();
            return (_mem, _imm, _version);
        }
    }

    public StoreStats GetStats()
    {
        lock (_stateLock)
        {
            return new StoreStats(
                _version.Level0.Count,
                _version.Level1.Count,
                _mem.ApproximateBytes,
                _imm is not null,
                Interlocked.Read(ref _flushes),
                Interlocked.Read(ref _compactions),
                Interlocked.Read(ref _bytesFlushed),
                Interlocked.Read(ref _bytesCompacted));
        }
    }

    /// <summary>Live table file numbers per level (for tests and diagnostics).</summary>
    internal (long[] Level0, long[] Level1) GetTableNumbers()
    {
        lock (_stateLock)
        {
            return (_version.Level0.Select(t => t.FileNumber).ToArray(), _version.Level1.Select(t => t.FileNumber).ToArray());
        }
    }

    // ------------------------------------------------------------------ background work

    private void BackgroundLoop()
    {
        var ct = _shutdown.Token;
        while (true)
        {
            try
            {
                _workSignal.Wait(ct);
            }
            catch (OperationCanceledException)
            {
                return;
            }

            try
            {
                bool flushPending;
                lock (_stateLock) flushPending = _imm is not null;
                if (flushPending) FlushImmutable();

                while (!ct.IsCancellationRequested && Volatile.Read(ref _version).Level0.Count >= _options.Level0CompactionTrigger)
                    CompactLevel0();

                var request = Interlocked.Exchange(ref _compactRequest, null);
                if (request is not null)
                {
                    if (Volatile.Read(ref _version).Level0.Count > 0) CompactLevel0();
                    request.TrySetResult();
                }
            }
            catch (Exception ex)
            {
                // A failed flush/compaction leaves the store readable but it stops accepting writes;
                // everything acknowledged so far is still in the WAL and is recovered on reopen.
                _backgroundError = ex;
                lock (_stateLock) Monitor.PulseAll(_stateLock);
                Interlocked.Exchange(ref _compactRequest, null)?.TrySetException(ex);
                return;
            }
        }
    }

    private void FlushImmutable()
    {
        Memtable imm;
        long logLimit;
        lock (_stateLock)
        {
            imm = _imm!;
            logLimit = _immLogLimit;
        }

        var current = _version; // only this thread replaces _version
        IReadOnlyList<SSTableReader> level0 = current.Level0;
        if (!imm.IsEmpty)
        {
            long number = NewFileNumber();
            string path = FileNames.Table(_dir, number);
            using (var writer = new SSTableWriter(path, _options.BlockSizeBytes, _options.BloomBitsPerKey))
            {
                foreach (var entry in imm.Scan()) writer.Add(entry); // tombstones kept: they shadow older levels
                writer.Finish();
            }
            Fault(FaultPoints.FlushTableWritten);
            var table = SSTableReader.Open(path, number);
            level0 = [table, .. current.Level0];
            Interlocked.Add(ref _bytesFlushed, table.FileSize);
        }

        var next = new Version(level0, current.Level1);
        try
        {
            SaveManifest(next, logLimit);
            Fault(FaultPoints.FlushManifestSaved);
        }
        catch
        {
            next.Release();
            throw;
        }

        Install(next, () =>
        {
            _imm = null;
            _logNumber = logLimit;
        });
        DeleteWalsBefore(logLimit);
        Interlocked.Increment(ref _flushes);
    }

    private void CompactLevel0()
    {
        var current = _version;
        if (current.Level0.Count == 0) return;

        byte[] smallest = current.Level0.Select(t => t.SmallestKey).Min(KeyComparer.Instance)!;
        byte[] largest = current.Level0.Select(t => t.LargestKey).Max(KeyComparer.Instance)!;
        var overlapping = current.Level1.Where(t => t.Overlaps(smallest, largest)).ToList();

        // Newest first: L0 tables in order, then the overlapping L1 run (sorted and disjoint, so one source).
        var sources = new List<IEnumerable<KvEntry>>();
        foreach (var t in current.Level0) sources.Add(t.Scan());
        sources.Add(overlapping.SelectMany(t => t.Scan()));

        // L1 is the bottom level and every older version of these keys is an input, so tombstones can go.
        var outputs = WriteTables(MergingIterator.Merge(sources, dropTombstones: true));

        Version next;
        try
        {
            Fault(FaultPoints.CompactionTablesWritten);
            var level1 = current.Level1.Except(overlapping).Concat(outputs)
                .OrderBy(t => t.SmallestKey, KeyComparer.Instance).ToList();
            next = new Version([], level1);
        }
        catch
        {
            foreach (var t in outputs) t.CloseUnreferenced();
            throw;
        }

        try
        {
            SaveManifest(next, _logNumber);
            Fault(FaultPoints.CompactionManifestSaved);
        }
        catch
        {
            next.Release();
            throw;
        }

        foreach (var t in current.Level0) t.MarkObsolete();
        foreach (var t in overlapping) t.MarkObsolete();
        Install(next, null);

        Interlocked.Increment(ref _compactions);
        Interlocked.Add(ref _bytesCompacted, outputs.Sum(t => t.FileSize));
    }

    /// <summary>Writes a sorted stream into tables of roughly TargetFileSizeBytes each.</summary>
    private List<SSTableReader> WriteTables(IEnumerable<KvEntry> entries)
    {
        var outputs = new List<SSTableReader>();
        SSTableWriter? writer = null;
        long number = 0;
        try
        {
            foreach (var entry in entries)
            {
                if (writer is null)
                {
                    number = NewFileNumber();
                    writer = new SSTableWriter(FileNames.Table(_dir, number), _options.BlockSizeBytes, _options.BloomBitsPerKey);
                }
                writer.Add(entry);
                if (writer.EstimatedSize >= _options.TargetFileSizeBytes)
                {
                    outputs.Add(FinishTable(writer, number));
                    writer = null;
                }
            }
            if (writer is not null)
            {
                outputs.Add(FinishTable(writer, number));
                writer = null;
            }
            return outputs;
        }
        catch
        {
            writer?.Dispose();
            foreach (var t in outputs) t.CloseUnreferenced();
            throw;
        }

        SSTableReader FinishTable(SSTableWriter w, long n)
        {
            using (w) w.Finish();
            return SSTableReader.Open(FileNames.Table(_dir, n), n);
        }
    }

    private void Install(Version next, Action? alsoUnderLock)
    {
        Version old;
        lock (_stateLock)
        {
            old = _version;
            _version = next;
            alsoUnderLock?.Invoke();
            Monitor.PulseAll(_stateLock);
        }
        old.Release(); // obsolete tables are closed and deleted once the last reader lets go
    }

    private void SaveManifest(Version version, long logNumber) =>
        Manifest.Save(_dir, new ManifestData(
            Interlocked.Read(ref _nextFileNumber),
            logNumber,
            version.Level0.Select(t => t.FileNumber).ToArray(),
            version.Level1.Select(t => t.FileNumber).ToArray()), _options.FaultInjector);

    private void DeleteWalsBefore(long logNumber)
    {
        foreach (string path in System.IO.Directory.EnumerateFiles(_dir, "*" + FileNames.WalExtension))
        {
            if (FileNames.TryParse(path, out long n, out _) && n < logNumber)
            {
                try { File.Delete(path); } catch (IOException) { /* removed on next open */ }
            }
        }
    }

    private long NewFileNumber() => Interlocked.Increment(ref _nextFileNumber) - 1;

    private void Fault(string point) => _options.FaultInjector?.Invoke(point);

    // ------------------------------------------------------------------ lifecycle

    private void ThrowIfDisposed() => ObjectDisposedException.ThrowIf(_disposed, this);

    private void ThrowIfUnusable()
    {
        ThrowIfDisposed();
        if (_walError is { } walError)
            throw new InvalidOperationException("The store stopped accepting writes after a WAL write failed.", walError);
        if (_backgroundError is { } bgError)
            throw new InvalidOperationException("The store stopped accepting writes after a background flush/compaction failed.", bgError);
    }

    /// <summary>
    /// Closes the store. The memtable is not flushed: its contents are already in the WAL and are
    /// replayed on the next open, exactly as after a crash.
    /// </summary>
    public void Dispose()
    {
        lock (_writeLock)
        {
            if (_disposed) return;
            _disposed = true;
        }
        _shutdown.Cancel();
        _background.Join();
        lock (_stateLock) Monitor.PulseAll(_stateLock);
        Interlocked.Exchange(ref _compactRequest, null)?.TrySetCanceled();
        _wal.Dispose();
        _version.Release();
        _lockFile.Dispose();
        _workSignal.Dispose();
        _shutdown.Dispose();
    }
}
