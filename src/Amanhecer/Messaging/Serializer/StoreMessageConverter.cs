using System.Collections.Generic;
using System.Net.Mime;
using Amanhecer.Abstractions;
using Amanhecer.Abstractions.Messaging;

namespace Amanhecer.Messaging.Serializer;

/// <summary>
/// Converts persisted store messages back to transport envelopes.
/// </summary>
public static class StoreMessageConverter
{
    /// <summary>Rebuilds a transport envelope from its persisted representation.</summary>
    /// <param name="store">The persisted representation.</param>
    /// <returns>The reconstructed transport envelope.</returns>
    public static Message ToMessage(StoreMessage store)
    {
        var headers = new Dictionary<string, object?>(store.Headers.Count);
        foreach (var header in store.Headers)
        {
            headers[header.Key] = header.Value;
        }

        return new Message
        {
            Baggage = store.Baggage is { Length: > 0 } baggage ? Baggage.FromString(baggage) : null,
            ContentEncoding = store.ContentEncoding,
            ContentType = new ContentType(store.ContentType),
            CorrelationId = store.CorrelationId,
            DataRef = store.DataRef,
            DataSchema = store.DataSchema,
            Headers = headers,
            Id = store.Id,
            Payload = store.Payload,
            PartitionKey = store.PartitionKey,
            ReplyTo = store.ReplyTo,
            Source = store.Source,
            SpecVersion = store.SpecVersion,
            Subject = store.Subject,
            Time = store.Time,
            TraceParent = store.TraceParent,
            TraceState = store.TraceState is { Length: > 0 } traceState ? TraceState.FromString(traceState) : null,
            Type = store.Type
        };
    }
}
