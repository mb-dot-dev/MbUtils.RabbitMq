namespace MbUtils.RabbitMq.Producer;

/// <summary>Creates (and caches) one <see cref="IMessageProducer"/> per queue.</summary>
public interface IMessageProducerFactory
{
   /// <summary>
   /// Returns the producer for <paramref name="queueName"/>, declaring the queue (durable) on first use.
   /// The factory owns the returned producer; do not dispose it.
   /// </summary>
   ValueTask<IMessageProducer> CreateAsync(string queueName, CancellationToken cancellationToken = default);
}
