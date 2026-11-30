using System.Text.Json;
using System.Text.Json.Serialization;

namespace Kv.Storage.Lsm;

/// <summary>
/// The durable description of the store: which SSTables are live and which WAL files still hold
/// unflushed data. Rewritten whole on every change via write-temp, fsync, rename, so it is always
/// either the old or the new version, never a mix.
/// </summary>
internal sealed record ManifestData(
    long NextFileNumber,
    long LogNumber,
    long[] Level0,
    long[] Level1)
{
    public static ManifestData Empty => new(1, 0, [], []);
}

[JsonSerializable(typeof(ManifestData))]
[JsonSourceGenerationOptions(WriteIndented = true, PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
internal sealed partial class ManifestJsonContext : JsonSerializerContext;

internal static class Manifest
{
    public static ManifestData? Load(string directory)
    {
        string path = FileNames.Manifest(directory);
        if (!File.Exists(path)) return null;
        byte[] json = File.ReadAllBytes(path);
        return JsonSerializer.Deserialize(json, ManifestJsonContext.Default.ManifestData)
               ?? throw new InvalidDataException("Manifest is empty.");
    }

    public static void Save(string directory, ManifestData data, Action<string>? faultInjector)
    {
        string path = FileNames.Manifest(directory);
        string temp = path + ".tmp";
        byte[] json = JsonSerializer.SerializeToUtf8Bytes(data, ManifestJsonContext.Default.ManifestData);
        using (var stream = new FileStream(temp, FileMode.Create, FileAccess.Write, FileShare.None, bufferSize: 0))
        {
            stream.Write(json);
            stream.Flush(flushToDisk: true);
        }
        faultInjector?.Invoke(FaultPoints.ManifestBeforeRename);
        File.Move(temp, path, overwrite: true); // MoveFileEx(REPLACE_EXISTING) / rename(2): atomic swap
    }
}
