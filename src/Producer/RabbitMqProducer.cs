using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;

namespace MbUtils.RabbitMq.Producer;

internal sealed class RabbitMqProducer(IChannel channel, string queueName) : IMessageProducer, IAsyncDisposable
{
   private static readonly CreateChannelOptions ChannelOptions = new(
      publisherConfirmationsEnabled: true,
      publisherConfirmationTrackingEnabled: true);

   public static async Task<RabbitMqProducer> CreateAsync(IConnection connection, string queueName)
   {
      var channel = await connection.CreateChannelAsync(ChannelOptions);
      try
      {
         await channel.QueueDeclareAsync(queueName, durable: true, exclusive: false, autoDelete: false);
      }
      catch
      {
         await channel.DisposeAsync();
         throw;
      }

      return new RabbitMqProducer(channel, queueName);
   }

   public async ValueTask<PublishResult> ProduceAsync(ReadOnlyMemory<byte> message, CancellationToken cancellationToken = default)
   {
      // A fresh instance per publish: the client may annotate the properties (confirmation tracking headers).
      var properties = new BasicProperties { DeliveryMode = DeliveryModes.Persistent };

      try
      {
         await channel.BasicPublishAsync(
            exchange: string.Empty,
            routingKey: queueName,
            mandatory: true,
            basicProperties: properties,
            body: message,
            cancellationToken: cancellationToken);

         return new PublishResult.Confirmed();
      }
      catch (PublishReturnException e)
      {
         return new PublishResult.Returned(e.ReplyCode, e.ReplyText);
      }
      catch (PublishException)
      {
         return new PublishResult.Nacked();
      }
   }

   public ValueTask DisposeAsync() => channel.DisposeAsync();
}
