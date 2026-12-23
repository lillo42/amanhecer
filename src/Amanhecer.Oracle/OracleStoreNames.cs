using System;

namespace Amanhecer.Oracle;

internal static class OracleStoreNames
{
    public static string Create(string table, string suffix)
    {
        var name = $"{table}_{suffix}";
        if (name.Length <= 128)
        {
            return name;
        }
        uint hash = 2166136261;
        foreach (var character in table)
        {
            hash = unchecked((hash ^ character) * 16777619);
        }
        var prefixLength = 128 - suffix.Length - 10;
        return $"{table.Substring(0, prefixLength)}_{hash:x8}_{suffix}";
    }

    public static string Quote(string identifier)
    {
        if (string.IsNullOrWhiteSpace(identifier))
        {
            throw new ArgumentException("An Oracle identifier cannot be empty.", nameof(identifier));
        }
        return $"\"{identifier.Replace("\"", "\"\"")}\"";
    }

    public static string Table(string? schema, string table) =>
        schema is null ? Quote(table) : $"{Quote(schema)}.{Quote(table)}";
}
