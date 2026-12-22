using System;

namespace Amanhecer.Postgres;

internal static class PostgresStoreNames
{
    private const int MaxIdentifierLength = 63;

    public static string Create(string table, string suffix)
    {
        var name = $"{table}_{suffix}";
        if (name.Length <= MaxIdentifierLength)
        {
            return name;
        }

        uint hash = 2166136261;
        foreach (var character in table)
        {
            hash = unchecked((hash ^ character) * 16777619);
        }

        var prefixLength = MaxIdentifierLength - suffix.Length - 10;
        return $"{table.Substring(0, prefixLength)}_{hash:x8}_{suffix}";
    }
}
