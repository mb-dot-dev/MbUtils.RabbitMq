namespace MbUtils.RabbitMq.Consumer.Configuration;

/// <summary>Settings of the consumer <typeparamref name="TConsumer"/>.</summary>
public class RabbitMqConfiguration<TConsumer> where TConsumer : IMessageConsumer
{
   /// <summary>The durable queue to consume. Declared on start if it does not exist. Required.</summary>
   public string QueueName { get; set; } = string.Empty;

   /// <summary>
   /// How many unacknowledged messages the broker may deliver to this consumer at once. Defaults to 1.
   /// </summary>
   public ushort PrefetchCount { get; set; } = 1;
}
