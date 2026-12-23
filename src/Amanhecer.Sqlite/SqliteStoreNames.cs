using System;
using System.Globalization;

namespace Amanhecer.Sqlite;

internal static class SqliteStoreNames
{
    public static string Create(string table, string suffix) => $"{table}_{suffix}";

    public static string Quote(string identifier)
    {
        if (string.IsNullOrWhiteSpace(identifier))
        {
            throw new ArgumentException("A SQLite identifier cannot be empty.", nameof(identifier));
        }

        return $"\"{identifier.Replace("\"", "\"\"")}\"";
    }

    public static string Table(string? schema, string table)
    {
        if (!string.IsNullOrEmpty(schema) && !string.Equals(schema, "main", StringComparison.OrdinalIgnoreCase))
        {
            throw new NotSupportedException("SQLite stores support only the default 'main' schema.");
        }

        return Quote(table);
    }

    public static string Timestamp(DateTimeOffset value) =>
        value.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture);
}
