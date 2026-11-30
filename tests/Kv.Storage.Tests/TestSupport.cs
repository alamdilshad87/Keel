using System.Text;

namespace Kv.Storage.Tests;

/// <summary>A unique temp directory, deleted on dispose.</summary>
public sealed class TempDir : IDisposable
{
    public string Path { get; } = System.IO.Path.Combine(System.IO.Path.GetTempPath(), "keel-tests", Guid.NewGuid().ToString("N"));

    public TempDir() => Directory.CreateDirectory(Path);

    public string File(string name) => System.IO.Path.Combine(Path, name);

    public void Dispose()
    {
        for (int attempt = 0; attempt < 5; attempt++)
        {
            try
            {
                if (Directory.Exists(Path)) Directory.Delete(Path, recursive: true);
                return;
            }
            catch (IOException) { Thread.Sleep(100); }
            catch (UnauthorizedAccessException) { Thread.Sleep(100); }
        }
    }
}

/// <summary>The obvious reference implementation the store is checked against.</summary>
public sealed class Model
{
    public SortedDictionary<byte[], byte[]> Data { get; } = new(KeyComparer.Instance);

    public void Apply(WriteBatch batch)
    {
        foreach (var (key, value) in batch.Operations)
        {
            if (value is null) Data.Remove(key);
            else Data[key] = value;
        }
    }

    public Model Clone()
    {
        var copy = new Model();
        foreach (var (k, v) in Data) copy.Data[k] = v;
        return copy;
    }

    public bool SameAs(IEnumerable<KeyValuePair<byte[], byte[]>> actual)
    {
        using var e = actual.GetEnumerator();
        foreach (var (k, v) in Data)
        {
            if (!e.MoveNext()) return false;
            if (!e.Current.Key.AsSpan().SequenceEqual(k) || !e.Current.Value.AsSpan().SequenceEqual(v)) return false;
        }
        return !e.MoveNext();
    }
}

public static class Bytes
{
    public static byte[] Of(string s) => Encoding.UTF8.GetBytes(s);

    public static string Str(byte[] b) => Encoding.UTF8.GetString(b);
}
