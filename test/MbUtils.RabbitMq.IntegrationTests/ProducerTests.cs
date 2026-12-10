using System.Text;
using MbUtils.RabbitMq.Producer;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using RabbitMQ.Client;

namespace MbUtils.RabbitMq.IntegrationTests;

public sealed class ProducerTests(RabbitMqFixture broker) : IAsyncLifetime
{
   private IHost _host = null!;
   private IMessageProducerFactory Factory => _host.Services.GetRequiredService<IMessageProducerFactory>();
   private static CancellationToken Ct => TestContext.Current.CancellationToken;

   public async ValueTask InitializeAsync()
   {
      var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings());
      builder.Configuration.AddInMemoryCollection([
         new($"ConnectionStrings:{RabbitMqFixture.ConnectionName}", broker.ConnectionString),
      ]);
      builder.AddRabbitMqMessageProducer(RabbitMqFixture.ConnectionName);

      _host = builder.Build();
      await _host.StartAsync(Ct);
   }

   public async ValueTask DisposeAsync()
   {
      await _host.StopAsync(CancellationToken.None);
      _host.Dispose();
   }

   [Fact]
   public async Task Produce_is_confirmed_and_delivers_a_persistent_message()
   {
      var queue = RabbitMqFixture.UniqueQueueName("produce");
      var producer = await Factory.CreateAsync(queue, Ct);

      var result = await producer.ProduceAsync(Encoding.UTF8.GetBytes("hello"), Ct);

      Assert.IsType<PublishResult.Confirmed>(result.Value);
      var message = await broker.GetAsync(queue);
      Assert.NotNull(message);
      Assert.Equal("hello", Encoding.UTF8.GetString(message.Body.Span));
      Assert.Equal(DeliveryModes.Persistent, message.BasicProperties.DeliveryMode);
   }

   [Fact]
   public async Task CreateAsync_declares_a_durable_queue()
   {
      var queue = RabbitMqFixture.UniqueQueueName("declare");

      await Factory.CreateAsync(queue, Ct);

      // Passive declare throws if the queue does not exist.
      await using var channel = await broker.Connection.CreateChannelAsync(cancellationToken: Ct);
      var declared = await channel.QueueDeclarePassiveAsync(queue, Ct);
      Assert.Equal(queue, declared.QueueName);
   }

   [Fact]
   public async Task CreateAsync_returns_one_producer_per_queue_even_when_called_concurrently()
   {
      var queue = RabbitMqFixture.UniqueQueueName("cached");

      var producers = await Task.WhenAll(Enumerable.Range(0, 20).Select(_ => Factory.CreateAsync(queue, Ct).AsTask()));

      Assert.All(producers, p => Assert.Same(producers[0], p));
   }

   [Fact]
   public async Task Concurrent_produces_are_all_confirmed_and_delivered()
   {
      const int count = 200;
      var queue = RabbitMqFixture.UniqueQueueName("concurrent");
      var producer = await Factory.CreateAsync(queue, Ct);

      var results = await Task.WhenAll(Enumerable.Range(0, count)
         .Select(i => producer.ProduceAsync(Encoding.UTF8.GetBytes($"m{i}"), Ct).AsTask()));

      Assert.All(results, r => Assert.IsType<PublishResult.Confirmed>(r.Value));
      Assert.Equal((uint)count, await broker.MessageCountAsync(queue));
   }

   [Fact]
   public async Task Produce_to_a_deleted_queue_is_Returned_as_unroutable()
   {
      var queue = RabbitMqFixture.UniqueQueueName("deleted");
      var producer = await Factory.CreateAsync(queue, Ct);
      await using (var channel = await broker.Connection.CreateChannelAsync(cancellationToken: Ct))
      {
         await channel.QueueDeleteAsync(queue, cancellationToken: Ct);
      }

      var result = await producer.ProduceAsync(Encoding.UTF8.GetBytes("lost"), Ct);

      var returned = Assert.IsType<PublishResult.Returned>(result.Value);
      Assert.Equal(312, returned.ReplyCode); // NO_ROUTE
   }

   [Fact]
   public async Task Produce_refused_by_the_broker_is_Nacked()
   {
      var queue = RabbitMqFixture.UniqueQueueName("full");
      await broker.SetQueuePolicyAsync(queue, """{"max-length":1,"overflow":"reject-publish"}""");
      var producer = await Factory.CreateAsync(queue, Ct);

      var first = await producer.ProduceAsync(Encoding.UTF8.GetBytes("fits"), Ct);
      var second = await producer.ProduceAsync(Encoding.UTF8.GetBytes("overflows"), Ct);

      Assert.IsType<PublishResult.Confirmed>(first.Value);
      Assert.IsType<PublishResult.Nacked>(second.Value);
   }

   [Fact]
   public async Task CreateAsync_rejects_a_blank_queue_name()
   {
      await Assert.ThrowsAsync<ArgumentException>(() => Factory.CreateAsync(" ", Ct).AsTask());
   }
}
