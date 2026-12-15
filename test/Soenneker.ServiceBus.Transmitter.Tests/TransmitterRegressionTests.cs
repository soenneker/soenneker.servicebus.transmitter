using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace Audit;

public class TransmitterRegressionTests
{
    private static void Check(bool condition, string message)
    {
        if (!condition) throw new InvalidOperationException(message);
    }

    [Test]
    [Arguments(true, 1)]
    [Arguments(false, 1)]
    [Arguments(true, 3)]
    [Arguments(false, 3)]
    public async Task GeneratedMetadataIsUsedForEveryBatchSize(bool queued, int size, CancellationToken cancellationToken)
    {
        var f = new Fixture();
        Soenneker.ServiceBus.Transmitter.Abstract.IServiceBusTransmitter transmitter = f.Transmitter;
        Soenneker.Messages.Base.Message[] messages = Enumerable.Range(0, size).Select(i => Payload.Create(i.ToString())).ToArray();
        await transmitter.SendMessages(messages, TestJsonContext.Default, queued, cancellationToken);
        Check(f.Builder.ContextCalls == size && f.Builder.Calls == size, "All concrete messages must use generated metadata exactly once");
        if (queued) await f.DrainOne();
        Check(f.Sender.Sent.Count == size, "Missing messages");
        for (int i = 0; i < size; i++)
            Check(f.Sender.Sent[i].Body.ToString().Contains($"\"content\":\"{i}\""), "Runtime payload lost");
    }

    [Test]
    public async Task GeneratedMetadataPreservesQueuedSnapshot(CancellationToken cancellationToken)
    {
        var f = new Fixture();
        var message = Payload.Create("before");
        await f.Transmitter.SendMessage(message, TestJsonContext.Default, cancellationToken: cancellationToken);
        message.Content = "after";
        await f.DrainOne();
        Check(f.Builder.ContextCalls == 1 && f.Sender.Sent.Single().Body.ToString().Contains("\"content\":\"before\""), "Queued body changed");
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task BatchSplitsWithoutLosingOrDuplicatingMessages(bool queued, CancellationToken cancellationToken)
    {
        var f = new Fixture();
        var input = Enumerable.Range(0, 7).Select(i => Payload.Create(i.ToString())).ToArray();
        await f.Transmitter.SendMessages(input, queued, cancellationToken: cancellationToken);
        if (queued) await f.DrainOne();
        Check(f.Sender.BatchSends == 4, "Expected four batches");
        Check(f.Sender.Sent.Count == 7 && f.Builder.Calls == 7, "Every message must be built and sent once");
        for (int i = 0; i < 7; i++)
            Check(f.Sender.Sent[i].Body.ToString().Contains($"\"content\":\"{i}\""), "Message order changed");
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task OversizedBatchEnvelopeOnlyFallsBackForThatMessage(bool queued, CancellationToken cancellationToken)
    {
        var f = new Fixture();
        var input = Enumerable.Range(0, 6).Select(i => Payload.Create(i.ToString())).ToArray();
        input[2].Id = "oversize";
        await f.Transmitter.SendMessages(input, queued, cancellationToken: cancellationToken);
        if (queued) await f.DrainOne();
        Check(f.Sender.SingleSends == 1, "Only oversized message should use individual send");
        Check(f.Sender.Sent.Count == 6 && f.Builder.Calls == 6, "No duplicate serialization or send");
        Check(f.Sender.BatchSends == 3, "Later messages must remain batched");
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task RejectedMessagesDoNotTriggerAzureAccess(bool queued, CancellationToken cancellationToken)
    {
        var f = new Fixture(); f.Builder.RejectAll = true;
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await f.Transmitter.SendMessage(Payload.Create(), queued, cancellationToken: cancellationToken));
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await f.Transmitter.SendMessages(new[] { Payload.Create() }, queued, cancellationToken: cancellationToken));
        await f.Transmitter.SendMessages(new[] { Payload.Create(), Payload.Create() }, queued, cancellationToken: cancellationToken);
        Check(f.Builder.Calls == 4, "Every rejected message must be built once");
        Check(f.Senders.Gets == 0 && f.Sender.CreatedBatches == 0, "Rejected bodies should not create clients or batches");
    }

    [Test]
    public async Task MixedQueuesAreRejectedBeforeSerialization(CancellationToken cancellationToken)
    {
        var f = new Fixture(); var one = Payload.Create(); var two = Payload.Create(); two.Queue = "other";
        await f.Transmitter.SendMessages(new[] { one, two }, false, cancellationToken: cancellationToken);
        await f.Transmitter.SendMessages(new[] { one, two }, true, cancellationToken: cancellationToken);
        Check(f.Builder.Calls == 0 && f.Senders.Gets == 0, "Mixed queues must never be sent");
    }

    [Test]
    public async Task QueuedPayloadIsSnapshotAndRejectedSlotsAreNotSent(CancellationToken cancellationToken)
    {
        var f = new Fixture(true);
        var one = Payload.Create("before"); var rejected = Payload.Create(); rejected.Id = "reject";
        await f.Transmitter.SendMessages(new[] { one, rejected }, true, cancellationToken: cancellationToken);
        one.Content = "after";
        await f.DrainOne();
        Check(f.Sender.Sent.Count == 1 && f.Sender.SingleSends == 1, "Only valid message should be sent");
        Check(f.Sender.Sent[0].Body.ToString().Contains("before"), "Queued payload retained mutable application data");
    }

    [Test]
    public async Task CancellationAvoidsSerializationAndBatchRetry(CancellationToken cancellationToken)
    {
        var f = new Fixture(); using var canceled = new CancellationTokenSource(); canceled.Cancel();
        await Assert.ThrowsAsync<OperationCanceledException>(async () =>
            await f.Transmitter.SendMessage(Payload.Create(), true, canceled.Token));
        Check(f.Builder.Calls == 0, "Canceled queued request still serialized");
        f.Sender.CancelCreation = true;
        await f.Transmitter.SendMessages(new[] { Payload.Create(), Payload.Create() }, cancellationToken: cancellationToken);
        await Assert.ThrowsAsync<OperationCanceledException>(async () => await f.DrainOne());
        Check(f.Sender.CreatedBatches == 1, "Cancellation must not be retried");
        Check(f.Sender.BatchSends == 0 && f.Sender.SingleSends == 0, "Cancellation must not send or fall back to individual messages");
    }

    [Test]
    public async Task FailedReplacementFallsBackWithoutResendingCompletedBatch(CancellationToken cancellationToken)
    {
        var f = new Fixture(); f.Sender.FailReplacement = true;
        await f.Transmitter.SendMessages(Enumerable.Range(0, 5).Select(i => Payload.Create(i.ToString())).ToArray(), cancellationToken: cancellationToken);
        await f.DrainOne();
        Check(f.Sender.CreatedBatches == 4 && f.Sender.BatchSends == 1 && f.Sender.SingleSends == 3, "Retry or fallback count changed");
        Check(f.Sender.Sent.Count == 5, "Fallback lost or duplicated messages");
    }
}
