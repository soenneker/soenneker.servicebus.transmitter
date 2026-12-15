using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Text.Json.Serialization;
using System.Threading;
using System.Threading.Tasks;

namespace Soenneker.ServiceBus.Transmitter.Abstract;

/// <summary>
/// Builds and sends Soenneker message envelopes through Azure Service Bus, directly or through an in-process background queue.
/// </summary>
public interface IServiceBusTransmitter
{
    /// <summary>
    /// Builds and sends one message. By default, materializes it immediately and enqueues the Azure send for in-process background execution.
    /// </summary>
    /// <typeparam name="T">Type of value handled by the Service Bus Transmitter.</typeparam>
    /// <param name="msgModel">Msg Model for the send message operation.</param>
    /// <param name="useQueue">Whether to enqueue the Azure send for background execution instead of attempting it before returning.</param>
    /// <param name="cancellationToken">Token used to cancel the operation.</param>
    /// <returns>A task that completes when queued work has been accepted or the foreground send attempt has finished. Foreground failures and cancellation propagate to the caller; background failures are observed by the background queue.</returns>
    [RequiresUnreferencedCode("Message serialization uses reflection. Use the overload accepting a generated JsonSerializerContext.")]
    [RequiresDynamicCode("Message serialization may require runtime code generation. Use the overload accepting a generated JsonSerializerContext.")]
    ValueTask SendMessage<T>(T msgModel, bool useQueue = true, CancellationToken cancellationToken = default) where T : Messages.Base.Message;

    /// <summary>
    /// Builds and sends one message. By default, materializes it immediately and enqueues the Azure send for in-process background execution.
    /// </summary>
    /// <typeparam name="T">Type of value handled by the Service Bus Transmitter.</typeparam>
    /// <param name="msgModel">Msg Model for the send message operation.</param>
    /// <param name="jsonContext">Generated metadata covering each runtime message type.</param>
    /// <param name="useQueue">Whether to enqueue the Azure send for background execution instead of attempting it before returning.</param>
    /// <param name="cancellationToken">Token used to cancel the operation.</param>
    /// <returns>A task that completes when queued work has been accepted or the foreground send attempt has finished. Foreground failures and cancellation propagate to the caller; background failures are observed by the background queue.</returns>
    /// <exception cref="System.NotSupportedException">The implementation does not support generated JSON metadata.</exception>
    ValueTask SendMessage<T>(T msgModel, JsonSerializerContext jsonContext, bool useQueue = true, CancellationToken cancellationToken = default) where T : Messages.Base.Message
        => throw new System.NotSupportedException("This implementation does not support generated JSON metadata.");

    /// <summary>
    /// Builds and attempts to send one message without using the background queue. Failures and cancellation propagate to the caller.
    /// </summary>
    /// <typeparam name="TMsg">Type of msg used by the operation.</typeparam>
    /// <param name="msg">Msg for the internal send message operation.</param>
    /// <param name="cancellationToken">Token used to cancel the operation.</param>
    /// <returns>A task that completes when the internal send message operation is complete.</returns>
    [RequiresUnreferencedCode("Message serialization uses reflection. Use the overload accepting a generated JsonSerializerContext.")]
    [RequiresDynamicCode("Message serialization may require runtime code generation. Use the overload accepting a generated JsonSerializerContext.")]
    ValueTask InternalSendMessage<TMsg>(TMsg msg, CancellationToken cancellationToken = default) where TMsg : Messages.Base.Message;

    /// <summary>
    /// Builds and attempts to send one message without using the background queue. Failures and cancellation propagate to the caller.
    /// </summary>
    /// <typeparam name="TMsg">Type of msg used by the operation.</typeparam>
    /// <param name="msg">Msg for the internal send message operation.</param>
    /// <param name="jsonContext">Generated metadata covering each runtime message type.</param>
    /// <param name="cancellationToken">Token used to cancel the operation.</param>
    /// <returns>A task that completes when the internal send message operation is complete.</returns>
    /// <exception cref="System.NotSupportedException">The implementation does not support generated JSON metadata.</exception>
    ValueTask InternalSendMessage<TMsg>(TMsg msg, JsonSerializerContext jsonContext, CancellationToken cancellationToken = default) where TMsg : Messages.Base.Message
        => throw new System.NotSupportedException("This implementation does not support generated JSON metadata.");

    /// <summary>
    /// Builds and sends a same-queue message collection, using the in-process background queue by default.
    /// </summary>
    /// <typeparam name="T">Type of value handled by the Service Bus Transmitter.</typeparam>
    /// <param name="msgModels">msg Models to process.</param>
    /// <param name="useQueue">Whether to enqueue the Azure sends for background execution instead of attempting them before returning.</param>
    /// <param name="cancellationToken">Token used to cancel the operation.</param>
    /// <returns>A task that completes when queued work has been accepted or the foreground batch attempt has finished. Foreground failures and cancellation propagate to the caller; background failures are observed by the background queue.</returns>
    [RequiresUnreferencedCode("Message serialization uses reflection. Use the overload accepting a generated JsonSerializerContext.")]
    [RequiresDynamicCode("Message serialization may require runtime code generation. Use the overload accepting a generated JsonSerializerContext.")]
    ValueTask SendMessages<T>(IList<T> msgModels, bool useQueue = true, CancellationToken cancellationToken = default) where T : Messages.Base.Message;

    /// <summary>
    /// Builds and sends a same-queue message collection, using the in-process background queue by default.
    /// </summary>
    /// <typeparam name="T">Type of value handled by the Service Bus Transmitter.</typeparam>
    /// <param name="msgModels">msg Models to process.</param>
    /// <param name="jsonContext">Generated metadata covering each runtime message type.</param>
    /// <param name="useQueue">Whether to enqueue the Azure sends for background execution instead of attempting them before returning.</param>
    /// <param name="cancellationToken">Token used to cancel the operation.</param>
    /// <returns>A task that completes when queued work has been accepted or the foreground batch attempt has finished. Foreground failures and cancellation propagate to the caller; background failures are observed by the background queue.</returns>
    /// <exception cref="System.NotSupportedException">The implementation does not support generated JSON metadata.</exception>
    ValueTask SendMessages<T>(IList<T> msgModels, JsonSerializerContext jsonContext, bool useQueue = true, CancellationToken cancellationToken = default) where T : Messages.Base.Message
        => throw new System.NotSupportedException("This implementation does not support generated JSON metadata.");

    /// <summary>
    /// Builds and attempts to send a same-queue message collection without using the background queue. Failures and cancellation propagate to the caller.
    /// </summary>
    /// <typeparam name="T">Type of value handled by the Service Bus Transmitter.</typeparam>
    /// <param name="msgModels">msg Models to process.</param>
    /// <param name="cancellationToken">Token used to cancel the operation.</param>
    /// <returns>A task that completes when the internal send messages operation is complete.</returns>
    [RequiresUnreferencedCode("Message serialization uses reflection. Use the overload accepting a generated JsonSerializerContext.")]
    [RequiresDynamicCode("Message serialization may require runtime code generation. Use the overload accepting a generated JsonSerializerContext.")]
    ValueTask InternalSendMessages<T>(IList<T> msgModels, CancellationToken cancellationToken = default) where T : Messages.Base.Message;

    /// <summary>
    /// Builds and attempts to send a same-queue message collection without using the background queue. Failures and cancellation propagate to the caller.
    /// </summary>
    /// <typeparam name="T">Type of value handled by the Service Bus Transmitter.</typeparam>
    /// <param name="msgModels">msg Models to process.</param>
    /// <param name="jsonContext">Generated metadata covering each runtime message type.</param>
    /// <param name="cancellationToken">Token used to cancel the operation.</param>
    /// <returns>A task that completes when the internal send messages operation is complete.</returns>
    /// <exception cref="System.NotSupportedException">The implementation does not support generated JSON metadata.</exception>
    ValueTask InternalSendMessages<T>(IList<T> msgModels, JsonSerializerContext jsonContext, CancellationToken cancellationToken = default) where T : Messages.Base.Message
        => throw new System.NotSupportedException("This implementation does not support generated JSON metadata.");
}
