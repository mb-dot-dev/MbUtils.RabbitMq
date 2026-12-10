using RabbitMQ.Client;
using Testcontainers.RabbitMq;

namespace MbUtils.RabbitMq.IntegrationTests;

/// <summary>One RabbitMQ broker for the whole test run. Tests isolate themselves with unique queue names.</summary>
public sealed class RabbitMqFixture : IAsyncLifetime
{
   public const string ConnectionName = "messaging";

   private readonly RabbitMqContainer _container = new RabbitMqBuilder("rabbitmq:4-alpine").Build();

   public string ConnectionString => _container.GetConnectionString();

   /// <summary>A plain client connection for arranging and inspecting broker state.</summary>
   public IConnection Connection { get; private set; } = null!;

   public async ValueTask InitializeAsync()
   {
      await _container.StartAsync();
      Connection = await new ConnectionFactory { Uri = new Uri(ConnectionString) }.CreateConnectionAsync();
   }

   public async ValueTask DisposeAsync()
   {
      if (Connection is not null)
      {
         await Connection.DisposeAsync();
      }
      await _container.DisposeAsync();
   }

   public static string UniqueQueueName(string prefix) => $"{prefix}-{Guid.NewGuid():N}";

   /// <summary>Applies a broker policy (e.g. max-length, dead-lettering) to queues matching <paramref name="queueName"/>.</summary>
   public async Task SetQueuePolicyAsync(string queueName, string definitionJson)
   {
      var result = await _container.ExecAsync(
         ["rabbitmqctl", "set_policy", $"policy-{queueName}", $"^{queueName}$", definitionJson, "--apply-to", "queues"],
         TestContext.Current.CancellationToken);
      Assert.True(result.ExitCode == 0, result.Stderr);
   }

   public async Task<uint> MessageCountAsync(string queueName)
   {
      await using var channel = await Connection.CreateChannelAsync(cancellationToken: TestContext.Current.CancellationToken);
      return await channel.MessageCountAsync(queueName, TestContext.Current.CancellationToken);
   }

   public async Task<BasicGetResult?> GetAsync(string queueName)
   {
      await using var channel = await Connection.CreateChannelAsync(cancellationToken: TestContext.Current.CancellationToken);
      return await channel.BasicGetAsync(queueName, autoAck: true, TestContext.Current.CancellationToken);
   }

   public async Task PublishAsync(string queueName, string text)
   {
      await using var channel = await Connection.CreateChannelAsync(cancellationToken: TestContext.Current.CancellationToken);
      await channel.BasicPublishAsync(string.Empty, queueName, System.Text.Encoding.UTF8.GetBytes(text), TestContext.Current.CancellationToken);
   }
}
