using MbUtils.RabbitMq.Consumer;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;

namespace MbUtils.RabbitMq.IntegrationTests;

public sealed class ConsumerTests(RabbitMqFixture broker) : IAsyncDisposable
{
   private static readonly TimeSpan QuietPeriod = TimeSpan.FromMilliseconds(500);

   private readonly ConsumerScript _script = new();
   private readonly List<IHost> _hosts = [];
   private static CancellationToken Ct => TestContext.Current.CancellationToken;

   public async ValueTask DisposeAsync()
   {
      foreach (var host in _hosts)
      {
         await host.StopAsync(CancellationToken.None);
         host.Dispose();
      }
   }

   private IHost BuildHost(string queueName, string? prefetchCount = null)
   {
      var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings());
      var settings = new Dictionary<string, string?>
      {
         [$"ConnectionStrings:{RabbitMqFixture.ConnectionName}"] = broker.ConnectionString,
         ["Consumer:QueueName"] = queueName,
      };
      if (prefetchCount is not null)
      {
         settings["Consumer:PrefetchCount"] = prefetchCount;
      }
      builder.Configuration.AddInMemoryCollection(settings);
      builder.Services.AddSingleton(_script);
      builder.AddRabbitMqConsumer<ScriptedConsumer>(builder.Configuration.GetSection("Consumer"), RabbitMqFixture.ConnectionName);

      var host = builder.Build();
      _hosts.Add(host);
      return host;
   }

   /// <summary>Starts a consumer host and waits until the broker sees its consumer.</summary>
   private async Task<IHost> StartConsumerAsync(string queueName)
   {
      var host = BuildHost(queueName);
      await host.StartAsync(Ct);

      for (var i = 0; i < 100; i++)
      {
         // A fresh channel each time: a failed passive check (queue not declared yet) closes it.
         await using var channel = await broker.Connection.CreateChannelAsync(cancellationToken: Ct);
         try
         {
            if (await channel.ConsumerCountAsync(queueName, Ct) > 0)
            {
               return host;
            }
         }
         catch (OperationInterruptedException)
         {
         }
         await Task.Delay(50, Ct);
      }
      throw new TimeoutException($"No consumer on [{queueName}]");
   }

   [Fact]
   public async Task Ack_removes_the_message_from_the_queue()
   {
      var queue = RabbitMqFixture.UniqueQueueName("ack");
      await StartConsumerAsync(queue);

      await broker.PublishAsync(queue, "hello");

      Assert.Equal(("hello", 1), await _script.NextDeliveryAsync());
      await _script.AssertNoMoreDeliveriesAsync(QuietPeriod);
      Assert.Equal(0u, await broker.MessageCountAsync(queue));
   }

   [Fact]
   public async Task Requeue_redelivers_the_message()
   {
      var queue = RabbitMqFixture.UniqueQueueName("requeue");
      _script.Handle = (_, attempt, _) => Task.FromResult<ConsumeResult>(
         attempt == 1 ? new ConsumeResult.Requeue() : new ConsumeResult.Ack());
      await StartConsumerAsync(queue);

      await broker.PublishAsync(queue, "retry-me");

      Assert.Equal(("retry-me", 1), await _script.NextDeliveryAsync());
      Assert.Equal(("retry-me", 2), await _script.NextDeliveryAsync());
      await _script.AssertNoMoreDeliveriesAsync(QuietPeriod);
   }

   [Fact]
   public async Task Reject_does_not_redeliver_and_dead_letters_when_configured()
   {
      var queue = RabbitMqFixture.UniqueQueueName("reject");
      var deadLetterQueue = queue + "-dlq";
      await using (var channel = await broker.Connection.CreateChannelAsync(cancellationToken: Ct))
      {
         await channel.QueueDeclareAsync(deadLetterQueue, durable: true, exclusive: false, autoDelete: false, cancellationToken: Ct);
      }
      await broker.SetQueuePolicyAsync(queue, $$"""{"dead-letter-exchange":"","dead-letter-routing-key":"{{deadLetterQueue}}"}""");
      _script.Handle = (_, _, _) => Task.FromResult<ConsumeResult>(new ConsumeResult.Reject("poison"));
      await StartConsumerAsync(queue);

      await broker.PublishAsync(queue, "poison");

      Assert.Equal(("poison", 1), await _script.NextDeliveryAsync());
      await _script.AssertNoMoreDeliveriesAsync(QuietPeriod);
      Assert.Equal(1u, await broker.MessageCountAsync(deadLetterQueue));
   }

   [Fact]
   public async Task A_throwing_handler_rejects_the_message_and_keeps_consuming()
   {
      // Regression: the message used to stay unacked, which (prefetch 1) stalled the consumer for good.
      var queue = RabbitMqFixture.UniqueQueueName("throws");
      _script.Handle = (text, _, _) => text == "boom"
         ? throw new InvalidOperationException("boom")
         : Task.FromResult<ConsumeResult>(new ConsumeResult.Ack());
      await StartConsumerAsync(queue);

      await broker.PublishAsync(queue, "boom");
      await broker.PublishAsync(queue, "after");

      Assert.Equal(("boom", 1), await _script.NextDeliveryAsync());
      Assert.Equal(("after", 1), await _script.NextDeliveryAsync());
      await _script.AssertNoMoreDeliveriesAsync(QuietPeriod);
      Assert.Equal(0u, await broker.MessageCountAsync(queue));
   }

   [Fact]
   public async Task Shutdown_requeues_the_in_flight_message()
   {
      var queue = RabbitMqFixture.UniqueQueueName("shutdown");
      _script.Handle = async (_, _, cancellationToken) =>
      {
         await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
         return new ConsumeResult.Ack();
      };
      var host = await StartConsumerAsync(queue);

      await broker.PublishAsync(queue, "in-flight");
      await _script.NextDeliveryAsync();
      await host.StopAsync(Ct);

      Assert.Equal(1u, await broker.MessageCountAsync(queue));
   }

   [Fact]
   public async Task Stopping_the_consumer_leaves_the_shared_connection_open()
   {
      // Regression: each consumer used to close the connection that all consumers share.
      var queue = RabbitMqFixture.UniqueQueueName("shared");
      var host = await StartConsumerAsync(queue);
      var connection = host.Services.GetRequiredKeyedService<IConnection>(RabbitMqFixture.ConnectionName);

      await host.StopAsync(Ct);

      Assert.True(connection.IsOpen);
   }

   [Fact]
   public async Task Missing_queue_name_fails_on_start()
   {
      var host = BuildHost(queueName: "");

      var error = await Assert.ThrowsAsync<OptionsValidationException>(() => host.StartAsync(Ct));
      Assert.Contains("QueueName is required", error.Message);
   }

   [Fact]
   public async Task Zero_prefetch_count_fails_on_start()
   {
      var host = BuildHost(RabbitMqFixture.UniqueQueueName("prefetch"), prefetchCount: "0");

      var error = await Assert.ThrowsAsync<OptionsValidationException>(() => host.StartAsync(Ct));
      Assert.Contains("PrefetchCount must be at least 1", error.Message);
   }
}
