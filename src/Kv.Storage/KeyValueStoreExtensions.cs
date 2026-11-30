using System.Diagnostics.CodeAnalysis;
using System.Text;

namespace Kv.Storage;

/// <summary>UTF-8 string conveniences over the byte API.</summary>
public static class KeyValueStoreExtensions
{
    public static void Put(this IKeyValueStore store, string key, string value) =>
        store.Put(Encoding.UTF8.GetBytes(key), Encoding.UTF8.GetBytes(value));

    public static void Delete(this IKeyValueStore store, string key) =>
        store.Delete(Encoding.UTF8.GetBytes(key));

    public static bool TryGet(this IKeyValueStore store, string key, [NotNullWhen(true)] out string? value)
    {
        if (store.TryGet(Encoding.UTF8.GetBytes(key), out var bytes))
        {
            value = Encoding.UTF8.GetString(bytes);
            return true;
        }
        value = null;
        return false;
    }

    public static string? Get(this IKeyValueStore store, string key) =>
        store.TryGet(key, out string? value) ? value : null;
}
