using MbUtils.RabbitMq.Consumer.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;

namespace MbUtils.RabbitMq.Consumer;

internal sealed class ConsumerHostedService<TConsumer>(
   IOptions<RabbitMqConfiguration<TConsumer>> options,
   IConnection connection,
   IServiceScopeFactory scopeFactory,
   ILogger<ConsumerHostedService<TConsumer>> logger)
   : BackgroundService
   where TConsumer : class, IMessageConsumer
{
   private readonly RabbitMqConfiguration<TConsumer> _configuration = options.Value;

   protected override async Task ExecuteAsync(CancellationToken stoppingToken)
   {
      var queueName = _configuration.QueueName;

      // The connection is shared (owned by DI); this service only owns its channel.
      await using var channel = await connection.CreateChannelAsync(cancellationToken: stoppingToken);
      await channel.QueueDeclareAsync(queueName, durable: true, exclusive: false, autoDelete: false, cancellationToken: stoppingToken);
      await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: _configuration.PrefetchCount, global: false, stoppingToken);

      var consumer = new AsyncEventingBasicConsumer(channel);
      consumer.ReceivedAsync += (_, delivery) => HandleDeliveryAsync(channel, delivery, stoppingToken);

      var consumerTag = await channel.BasicConsumeAsync(queueName, autoAck: false, consumer, stoppingToken);
      Log.Consuming(logger, queueName, typeof(TConsumer).Name);

      await Task.Delay(Timeout.InfiniteTimeSpan, stoppingToken).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);

      // Stop new deliveries; anything unacknowledged is redelivered once the channel closes.
      if (channel.IsOpen)
      {
         await channel.BasicCancelAsync(consumerTag, noWait: false, CancellationToken.None);
      }
      Log.Stopped(logger, queueName);
   }

   private async Task HandleDeliveryAsync(IChannel channel, BasicDeliverEventArgs delivery, CancellationToken stoppingToken)
   {
      var result = await ConsumeAsync(delivery, stoppingToken);

      try
      {
         // Settle even when stopping: an ack that was earned should not be lost to cancellation.
         await (result switch
         {
            ConsumeResult.Ack => channel.BasicAckAsync(delivery.DeliveryTag, multiple: false, CancellationToken.None),
            ConsumeResult.Requeue => channel.BasicNackAsync(delivery.DeliveryTag, multiple: false, requeue: true, CancellationToken.None),
            ConsumeResult.Reject reject => RejectAsync(channel, delivery.DeliveryTag, reject.Reason),
         });
      }
      catch (AlreadyClosedException e)
      {
         Log.SettleFailed(logger, e, _configuration.QueueName, delivery.DeliveryTag);
      }
   }

   private async Task<ConsumeResult> ConsumeAsync(BasicDeliverEventArgs delivery, CancellationToken stoppingToken)
   {
      try
      {
         await using var scope = scopeFactory.CreateAsyncScope();
         var consumer = scope.ServiceProvider.GetRequiredService<TConsumer>();
         return await consumer.OnMessageAsync(delivery.Body, stoppingToken);
      }
      catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
      {
         return new ConsumeResult.Requeue();
      }
      catch (Exception e)
      {
         // Rejecting (not requeueing) avoids an endless redelivery loop on a poison message.
         Log.ConsumerFailed(logger, e, _configuration.QueueName, delivery.DeliveryTag);
         return new ConsumeResult.Reject();
      }
   }

   private ValueTask RejectAsync(IChannel channel, ulong deliveryTag, string? reason)
   {
      if (reason is not null)
      {
         Log.Rejected(logger, _configuration.QueueName, deliveryTag, reason);
      }

      return channel.BasicRejectAsync(deliveryTag, requeue: false, CancellationToken.None);
   }
}
