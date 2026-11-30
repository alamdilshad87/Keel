using System.Globalization;

namespace Kv.Storage.Lsm;

/// <summary>File naming: one counter numbers both WAL and SSTable files (<c>000007.wal</c>, <c>000008.sst</c>).</summary>
internal static class FileNames
{
    public const string WalExtension = ".wal";
    public const string TableExtension = ".sst";
    public const string TempExtension = ".tmp";

    public static string Manifest(string dir) => Path.Combine(dir, "MANIFEST");

    public static string Lock(string dir) => Path.Combine(dir, "LOCK");

    public static string Wal(string dir, long number) => Path.Combine(dir, $"{number:D6}{WalExtension}");

    public static string Table(string dir, long number) => Path.Combine(dir, $"{number:D6}{TableExtension}");

    /// <summary>Parses <c>000042.wal</c> / <c>000042.sst</c> into (42, ".wal").</summary>
    public static bool TryParse(string path, out long number, out string extension)
    {
        string name = Path.GetFileName(path);
        extension = Path.GetExtension(name);
        return long.TryParse(Path.GetFileNameWithoutExtension(name), NumberStyles.None, CultureInfo.InvariantCulture, out number);
    }
}

/// <summary>Named points where <see cref="StoreOptions.FaultInjector"/> is called.</summary>
internal static class FaultPoints
{
    public const string FlushTableWritten = "flush:table-written";
    public const string FlushManifestSaved = "flush:manifest-saved";
    public const string CompactionTablesWritten = "compaction:tables-written";
    public const string CompactionManifestSaved = "compaction:manifest-saved";
    public const string ManifestBeforeRename = "manifest:before-rename";
}
