namespace MbUtils.RabbitMq.Producer;

/// <summary>Publishes messages to a single queue.</summary>
public interface IMessageProducer
{
   /// <summary>
   /// Publishes a persistent message and waits for the broker to confirm it.
   /// </summary>
   /// <returns>The broker's verdict. Connection-level failures are still thrown as exceptions.</returns>
   ValueTask<PublishResult> ProduceAsync(ReadOnlyMemory<byte> message, CancellationToken cancellationToken = default);
}
