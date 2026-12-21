using System;
using System.Collections.Generic;
using System.Diagnostics;
using Amanhecer.Abstractions.Messaging;

namespace Amanhecer.Abstractions.Extensions;

/// <summary>
/// Extension methods to propagate tracing context from an <see cref="Activity"/> to a
/// <see cref="Message"/>.
/// </summary>
public static class MessageExtensions
{
    /// <summary>
    /// Copies the tracing context of the activity (trace state, trace parent and baggage) onto
    /// the message, without overwriting values already set on the message. Does nothing when
    /// the activity is <see langword="null"/>.
    /// </summary>
    /// <param name="message">The message to enrich.</param>
    /// <param name="activity">The activity whose tracing context is copied onto the message, if any.</param>
    public static void Enrich(this Message message, Activity? activity)
    {
        if (activity == null)
        {
            return;
        }

        if (message.TraceState == null && !string.IsNullOrEmpty(activity.TraceStateString))
        {
            message.TraceState = TraceState.FromString(activity.TraceStateString!);
        }

        if (string.IsNullOrEmpty(message.TraceParent))
        {
            message.TraceParent = activity.Id;
        }

        if (message.Baggage == null)
        {
            // Activity.Baggage enumerates the whole activity chain and can yield the same key
            // twice; the most local (first enumerated) value wins, as in the merge below.
            var baggage = new Baggage();
            foreach (var item in activity.Baggage)
            {
                if (!baggage.ContainsKey(item.Key))
                {
                    baggage.Add(item.Key, item.Value);
                }
            }

            message.Baggage = baggage;
        }
        else
        {
            foreach (var item in activity.Baggage)
            {
                if (!message.Baggage.ContainsKey(item.Key))
                {
                    message.Baggage.Add(item.Key, item.Value);
                }
            }
        }
    }

    /// <summary>
    /// Gets the first metadata value of type <typeparamref name="T"/> from the message's
    /// metadata, either stored under its type name or matched by type.
    /// </summary>
    /// <typeparam name="T">The metadata type to look up.</typeparam>
    /// <param name="message">The message holding the metadata.</param>
    /// <returns>The metadata value of type <typeparamref name="T"/>, or <c>null</c> when absent.</returns>
    public static T? GetMetadata<T>(this Message message)
    {
        if (message.Metadata.TryGetValue(GetMetadataName(typeof(T)), out var exact) && exact is T exactMetadata)
        {
            return exactMetadata;
        }

        foreach (var value in message.Metadata.Values)
        {
            if (value is T metadata)
            {
                return metadata;
            }
        }

        return default;
    }

    /// <summary>
    /// Gets the metadata value stored under the given key from the message's metadata.
    /// </summary>
    /// <typeparam name="T">The expected metadata type.</typeparam>
    /// <param name="message">The message holding the metadata.</param>
    /// <param name="key">The key the metadata is stored under.</param>
    /// <returns>The metadata value cast to <typeparamref name="T"/>, or <c>null</c> when absent.</returns>
    public static T? GetMetadata<T>(this Message message, string key)
    {
        if (message.Metadata.TryGetValue(key, out var value) && value is T metadata)
        {
            return metadata;
        }

        return default;
    }

    /// <summary>
    /// Gets the first metadata value of type <typeparamref name="T"/> from the message's
    /// metadata, throwing when it is not present.
    /// </summary>
    /// <typeparam name="T">The metadata type to look up.</typeparam>
    /// <param name="message">The message holding the metadata.</param>
    /// <returns>The metadata value of type <typeparamref name="T"/>.</returns>
    /// <exception cref="KeyNotFoundException">Thrown when the message holds no metadata of type <typeparamref name="T"/>.</exception>
    public static T GetRequiredMetadata<T>(this Message message)
    {
        if (message.GetMetadata<T>() is { } metadata)
        {
            return metadata;
        }

        throw new KeyNotFoundException($"The metadata '{GetMetadataName(typeof(T))}' was not found in the context.");
    }

    /// <summary>
    /// Gets the metadata value stored under the given key from the message's metadata,
    /// throwing when it is not present.
    /// </summary>
    /// <typeparam name="T">The expected metadata type.</typeparam>
    /// <param name="message">The message holding the metadata.</param>
    /// <param name="key">The key the metadata is stored under.</param>
    /// <returns>The metadata value cast to <typeparamref name="T"/>.</returns>
    /// <exception cref="KeyNotFoundException">Thrown when the message holds no metadata under the given key.</exception>
    public static T GetRequiredMetadata<T>(this Message message, string key)
    {
        if (message.Metadata.TryGetValue(key, out var value) && value is T metadata)
        {
            return metadata;
        }

        throw new KeyNotFoundException($"The metadata '{key}' was not found in the context.");
    }


    private static string GetMetadataName(Type type)
    {
        return type.FullName ?? type.Name;
    }
}