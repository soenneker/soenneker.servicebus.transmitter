using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;
using Soenneker.Extensions.Configuration;
using Soenneker.Extensions.Task;
using Soenneker.Extensions.ValueTask;
using Soenneker.ServiceBus.Message.Abstract;
using Soenneker.ServiceBus.Sender.Abstract;
using Soenneker.ServiceBus.Transmitter.Abstract;
using Soenneker.ServiceBus.Transmitter.Dtos;
using Soenneker.Utils.BackgroundQueue.Abstract;
using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Text.Json.Serialization;
using System.Threading;
using System.Threading.Tasks;

namespace Soenneker.ServiceBus.Transmitter;

public sealed class ServiceBusTransmitter : IServiceBusTransmitter
{
    private static readonly Func<ILogger, string, string, IDisposable?> _sendScope =
        LoggerMessage.DefineScope<string, string>("{sb.queue} {sb.type}");
    private static readonly Action<ILogger, string, Exception?> _logPayload =
        LoggerMessage.Define<string>(LogLevel.Information, new EventId(1, "Transmit"), "TX: {json}");

    private readonly ILogger<ServiceBusTransmitter> _logger;
    private readonly IBackgroundQueue _backgroundQueue;
    private readonly IServiceBusMessageUtil _serviceBusMessageUtil;
    private readonly IServiceBusSenderUtil _serviceBusSenderUtil;
    private readonly bool _enabled;
    private readonly bool _transmitterLogging;

    public ServiceBusTransmitter(ILogger<ServiceBusTransmitter> logger, IBackgroundQueue backgroundQueue, IServiceBusMessageUtil serviceBusMessageUtil,
        IServiceBusSenderUtil serviceBusSenderUtil, IConfiguration config)
    {
        _logger = logger;
        _backgroundQueue = backgroundQueue;
        _serviceBusMessageUtil = serviceBusMessageUtil;
        _serviceBusSenderUtil = serviceBusSenderUtil;
        _enabled = bool.Parse(config.GetStringStrict("Azure:ServiceBus:Enable"));
        _transmitterLogging = config.GetValue<bool>("Azure:ServiceBus:TransmitterLogging");
    }

    [RequiresUnreferencedCode("Message serialization uses reflection. Use the overload accepting a generated JsonSerializerContext.")]
    [RequiresDynamicCode("Message serialization may require runtime code generation. Use the overload accepting a generated JsonSerializerContext.")]
    public ValueTask SendMessage<TMessage>(TMessage message, bool useQueue = true, CancellationToken cancellationToken = default)
        where TMessage : Messages.Base.Message
        => SendMessageCore(message, useQueue, MessageBuilder<TMessage>.Reflection, cancellationToken);

    public ValueTask SendMessage<TMessage>(TMessage message, JsonSerializerContext jsonContext, bool useQueue = true, CancellationToken cancellationToken = default)
        where TMessage : Messages.Base.Message
        => SendMessageCore(message, useQueue, new MessageBuilder<TMessage>(jsonContext), cancellationToken);

    private ValueTask SendMessageCore<TMessage>(TMessage message, bool useQueue, MessageBuilder<TMessage> builder, CancellationToken cancellationToken)
        where TMessage : Messages.Base.Message
    {
        if (!_enabled)
        {
            _logger.LogWarning("ServiceBus disabled via config; skipping send.");
            return ValueTask.CompletedTask;
        }

        if (!useQueue)
            return InternalSendMessageCore(message, builder, cancellationToken);

        cancellationToken.ThrowIfCancellationRequested();
        ServiceBusMessage? built = builder.Build(_serviceBusMessageUtil, message);
        if (built is null)
            throw new InvalidOperationException("Service Bus message serialization failed.");

        // Only retain the materialized transport message, not the application object graph.
        var work = new QueuedSingle(this, message.Queue, message.Type, built);
        return _backgroundQueue.QueueValueTask(work,
            static (state, token) => state.Self.SendSingle(state.Queue, state.TypeName, state.Message, token), cancellationToken);
    }

    [RequiresUnreferencedCode("Message serialization uses reflection. Use the overload accepting a generated JsonSerializerContext.")]
    [RequiresDynamicCode("Message serialization may require runtime code generation. Use the overload accepting a generated JsonSerializerContext.")]
    public ValueTask InternalSendMessage<TMessage>(TMessage message, CancellationToken cancellationToken = default)
        where TMessage : Messages.Base.Message
        => InternalSendMessageCore(message, MessageBuilder<TMessage>.Reflection, cancellationToken);

    public ValueTask InternalSendMessage<TMessage>(TMessage message, JsonSerializerContext jsonContext, CancellationToken cancellationToken = default)
        where TMessage : Messages.Base.Message
        => InternalSendMessageCore(message, new MessageBuilder<TMessage>(jsonContext), cancellationToken);

    private ValueTask InternalSendMessageCore<TMessage>(TMessage message, MessageBuilder<TMessage> builder, CancellationToken cancellationToken)
        where TMessage : Messages.Base.Message
    {
        if (!_enabled)
            throw new InvalidOperationException("Service Bus is disabled.");

        try
        {
            cancellationToken.ThrowIfCancellationRequested();
            ServiceBusMessage? built = builder.Build(_serviceBusMessageUtil, message);
            if (built is null) throw new InvalidOperationException("Service Bus message serialization failed.");
            return SendSingle(message.Queue, message.Type, built, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "TX: error sending single message.");
            throw;
        }
    }

    private async ValueTask SendSingle(string queue, string type, ServiceBusMessage message, CancellationToken cancellationToken)
    {
        using IDisposable? scope = _sendScope(_logger, queue, type);
        try
        {
            cancellationToken.ThrowIfCancellationRequested();
            LogPayload(message);
            ServiceBusSender sender = await _serviceBusSenderUtil.Get(queue, cancellationToken).NoSync();
            await sender.SendMessageAsync(message, cancellationToken).NoSync();
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "TX: error sending single message.");
            throw;
        }
    }

    [RequiresUnreferencedCode("Message serialization uses reflection. Use the overload accepting a generated JsonSerializerContext.")]
    [RequiresDynamicCode("Message serialization may require runtime code generation. Use the overload accepting a generated JsonSerializerContext.")]
    public ValueTask SendMessages<TMessage>(IList<TMessage> messages, bool useQueue = true, CancellationToken cancellationToken = default)
        where TMessage : Messages.Base.Message
        => SendMessagesCore(messages, useQueue, MessageBuilder<TMessage>.Reflection, cancellationToken);

    public ValueTask SendMessages<TMessage>(IList<TMessage> messages, JsonSerializerContext jsonContext, bool useQueue = true, CancellationToken cancellationToken = default)
        where TMessage : Messages.Base.Message
        => SendMessagesCore(messages, useQueue, new MessageBuilder<TMessage>(jsonContext), cancellationToken);

    private ValueTask SendMessagesCore<TMessage>(IList<TMessage> messages, bool useQueue, MessageBuilder<TMessage> builder, CancellationToken cancellationToken)
        where TMessage : Messages.Base.Message
    {
        if (!_enabled)
        {
            _logger.LogWarning("ServiceBus disabled via config; skipping batch send.");
            return ValueTask.CompletedTask;
        }

        if (!useQueue)
            return InternalSendMessagesCore(messages, builder, cancellationToken);
        if (messages is null || messages.Count == 0)
            return ValueTask.CompletedTask;

        cancellationToken.ThrowIfCancellationRequested();
        if (messages.Count == 1)
            return SendMessageCore(messages[0], true, builder, cancellationToken);
        if (!ValidateQueues(messages, out string queue))
            return ValueTask.CompletedTask;

        int capacity = messages.Count;
        ServiceBusMessage? first = null;
        ServiceBusMessage[]? built = null;
        int count = 0;
        for (int i = 0; i < capacity; i++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            TMessage message = messages[i];
            ServiceBusMessage? transport = builder.Build(_serviceBusMessageUtil, message);
            if (transport is null)
                continue;

            if (first is null)
            {
                first = transport;
                continue;
            }

            if (built is null)
            {
                built = new ServiceBusMessage[capacity - i + 1];
                built[count++] = first;
            }
            built[count++] = transport;
        }

        if (first is null)
            return ValueTask.CompletedTask;

        Type runtimeType = messages[0].GetType();
        string typeName = runtimeType.FullName ?? runtimeType.Name;
        if (built is null)
        {
            var single = new QueuedSingle(this, queue, typeName, first);
            return _backgroundQueue.QueueValueTask(single,
                static (state, token) => state.Self.SendSingle(state.Queue, state.TypeName, state.Message, token), cancellationToken);
        }

        var work = new QueuedBatch(this, queue, typeName, built, count);
        return _backgroundQueue.QueueValueTask(work, static (state, token) => state.Self.SendQueuedBatch(state, token), cancellationToken);
    }

    [RequiresUnreferencedCode("Message serialization uses reflection. Use the overload accepting a generated JsonSerializerContext.")]
    [RequiresDynamicCode("Message serialization may require runtime code generation. Use the overload accepting a generated JsonSerializerContext.")]
    public ValueTask InternalSendMessages<TMessage>(IList<TMessage> messages, CancellationToken cancellationToken = default)
        where TMessage : Messages.Base.Message
        => InternalSendMessagesCore(messages, MessageBuilder<TMessage>.Reflection, cancellationToken);

    public ValueTask InternalSendMessages<TMessage>(IList<TMessage> messages, JsonSerializerContext jsonContext, CancellationToken cancellationToken = default)
        where TMessage : Messages.Base.Message
        => InternalSendMessagesCore(messages, new MessageBuilder<TMessage>(jsonContext), cancellationToken);

    private async ValueTask InternalSendMessagesCore<TMessage>(IList<TMessage> messages, MessageBuilder<TMessage> builder, CancellationToken cancellationToken)
        where TMessage : Messages.Base.Message
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (!_enabled) throw new InvalidOperationException("Service Bus is disabled.");
        if (messages is null || messages.Count == 0) return;
        if (messages.Count == 1)
        {
            await InternalSendMessageCore(messages[0], builder, cancellationToken).NoSync();
            return;
        }
        if (!ValidateQueues(messages, out string queue))
            return;

        Type runtimeType = messages[0].GetType();
        using IDisposable? scope = _sendScope(_logger, queue, runtimeType.FullName ?? runtimeType.Name);
        ServiceBusMessageBatch? batch = null;
        try
        {
            ServiceBusSender? sender = null;
            for (int i = 0; i < messages.Count; i++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                TMessage message = messages[i];
                ServiceBusMessage? built = builder.Build(_serviceBusMessageUtil, message);
                if (built is null)
                    continue;

                LogPayload(built);
                sender ??= await _serviceBusSenderUtil.Get(queue, cancellationToken).NoSync();
                batch ??= await sender.CreateMessageBatchAsync(cancellationToken).NoSync();
                if (batch.TryAddMessage(built))
                    continue;

                if (batch.Count > 0)
                {
                    await sender.SendMessagesAsync(batch, cancellationToken).NoSync();
                    batch.Dispose();
                    batch = null;
                    batch = await sender.CreateMessageBatchAsync(cancellationToken).NoSync();
                    if (batch.TryAddMessage(built))
                        continue;
                }

                // The individual message may fit even when its batch envelope does not.
                // Keep batching subsequent messages and never serialize this one twice.
                try
                {
                    await sender.SendMessageAsync(built, cancellationToken).NoSync();
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Failed to send individual message at index {Index}", i);
                    throw;
                }
            }

            if (batch is { Count: > 0 })
                await sender!.SendMessagesAsync(batch, cancellationToken).NoSync();
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "TX: error sending batch.");
            throw;
        }
        finally
        {
            batch?.Dispose();
        }
    }

    private async ValueTask SendQueuedBatch(QueuedBatch work, CancellationToken cancellationToken)
    {
        using IDisposable? scope = _sendScope(_logger, work.Queue, work.TypeName);
        ServiceBusMessageBatch? batch = null;
        try
        {
            cancellationToken.ThrowIfCancellationRequested();
            ServiceBusSender sender = await _serviceBusSenderUtil.Get(work.Queue, cancellationToken).NoSync();
            batch = await sender.CreateMessageBatchAsync(cancellationToken).NoSync();
            for (int i = 0; i < work.Count; i++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                ServiceBusMessage message = work.Messages[i];
                LogPayload(message);
                if (batch.TryAddMessage(message))
                    continue;

                if (batch.Count > 0)
                {
                    await sender.SendMessagesAsync(batch, cancellationToken).NoSync();
                    batch.Dispose();
                    batch = null;
                    try
                    {
                        batch = await CreateReplacementBatch(sender, cancellationToken).NoSync();
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException)
                    {
                        _logger.LogError(ex, "Failed to create new batch, falling back to individual message sending");
                        for (; i < work.Count; i++)
                        {
                            cancellationToken.ThrowIfCancellationRequested();
                            await sender.SendMessageAsync(work.Messages[i], cancellationToken).NoSync();
                        }
                        return;
                    }
                    if (batch.TryAddMessage(message))
                        continue;
                }

                await sender.SendMessageAsync(message, cancellationToken).NoSync();
            }

            if (batch.Count > 0)
                await sender.SendMessagesAsync(batch, cancellationToken).NoSync();
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "TX: error sending batch.");
            throw;
        }
        finally
        {
            batch?.Dispose();
        }
    }

    private async ValueTask<ServiceBusMessageBatch> CreateReplacementBatch(ServiceBusSender sender, CancellationToken cancellationToken)
    {
        for (int retry = 0; ; retry++)
        {
            try
            {
                return await sender.CreateMessageBatchAsync(cancellationToken).NoSync();
            }
            catch (Exception ex) when (ex is not OperationCanceledException && retry < 2)
            {
                _logger.LogWarning(ex, "Failed to create new batch, retry {RetryCount}/{MaxRetries}", retry + 1, 3);
                await Task.Delay(100 * (retry + 1), cancellationToken).NoSync();
            }
        }
    }

    private bool ValidateQueues<TMessage>(IList<TMessage> messages, out string queue) where TMessage : Messages.Base.Message
    {
        queue = messages[0].Queue;
        for (int i = 1, count = messages.Count; i < count; i++)
        {
            if (messages[i].Queue == queue)
                continue;

            _logger.LogError("All messages in a batch must target the same queue. Expected: {ExpectedQueue}, Found: {FoundQueue} at index {Index}",
                queue, messages[i].Queue, i);
            return false;
        }
        return true;
    }

    private void LogPayload(ServiceBusMessage message)
    {
        if (_transmitterLogging && _logger.IsEnabled(LogLevel.Information))
            _logPayload(_logger, message.Body.ToString(), null);
    }
}
