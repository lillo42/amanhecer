using System.Text.Json.Serialization;

namespace Amanhecer.Messaging.Serializer;

/// <summary>
/// Source-generated JSON serializer context used to serialize messages persisted in an
/// inbox or outbox store, without requiring runtime code generation.
/// </summary>
[JsonSourceGenerationOptions(
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
    DictionaryKeyPolicy = JsonKnownNamingPolicy.Unspecified)]
[JsonSerializable(typeof(StoreMessage))]
public partial class AmanhecerSerializerContext : JsonSerializerContext;