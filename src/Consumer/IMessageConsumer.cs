namespace MbUtils.RabbitMq.Consumer;

/// <summary>Handles messages delivered from the queue configured for this consumer.</summary>
/// <remarks>A new instance is resolved from a fresh DI scope for every message.</remarks>
public interface IMessageConsumer
{
   /// <summary>Processes one message and tells the host how to settle it.</summary>
   /// <param name="message">
   /// The message body. It is only valid until the returned task completes; copy it (<c>ToArray()</c>) to keep it longer.
   /// </param>
   /// <param name="cancellationToken">Signalled when the host is shutting down.</param>
   /// <returns>
   /// How to settle the message. Throwing is treated as <see cref="ConsumeResult.Reject"/>, except an
   /// <see cref="OperationCanceledException"/> during shutdown, which is treated as <see cref="ConsumeResult.Requeue"/>.
   /// </returns>
   Task<ConsumeResult> OnMessageAsync(ReadOnlyMemory<byte> message, CancellationToken cancellationToken);
}
