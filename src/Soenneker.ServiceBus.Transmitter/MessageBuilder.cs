using System;
using System.Diagnostics.CodeAnalysis;
using System.Text.Json.Serialization;
using Azure.Messaging.ServiceBus;
using Soenneker.ServiceBus.Message.Abstract;

namespace Soenneker.ServiceBus.Transmitter;

internal readonly struct MessageBuilder<TMessage> where TMessage : Messages.Base.Message
{
    private readonly JsonSerializerContext? _context;
    private readonly Func<IServiceBusMessageUtil, TMessage, ServiceBusMessage?>? _legacy;

    public MessageBuilder(JsonSerializerContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        _context = context;
    }

    private MessageBuilder(Func<IServiceBusMessageUtil, TMessage, ServiceBusMessage?> legacy) => _legacy = legacy;

    public static MessageBuilder<TMessage> Reflection
    {
        [RequiresUnreferencedCode("Reflective message serialization needs the runtime message members.")]
        [RequiresDynamicCode("Reflective message serialization may require runtime code generation.")]
        get => new(static (util, value) => util.BuildMessage(value, value.Type));
    }

    public ServiceBusMessage? Build(IServiceBusMessageUtil util, TMessage message) =>
        _context is not null ? util.BuildMessage(message, message.Type, _context) : _legacy!(util, message);
}
