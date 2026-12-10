using System.Collections.Concurrent;
using RabbitMQ.Client;

namespace MbUtils.RabbitMq.Producer;

internal sealed class RabbitMqProducerFactory(IConnection connection) : IMessageProducerFactory, IAsyncDisposable
{
   // Lazy<Task> so concurrent first calls for the same queue open exactly one channel.
   private readonly ConcurrentDictionary<string, Lazy<Task<RabbitMqProducer>>> _producers = new();

   public async ValueTask<IMessageProducer> CreateAsync(string queueName, CancellationToken cancellationToken = default)
   {
      ArgumentException.ThrowIfNullOrWhiteSpace(queueName);

      var entry = _producers.GetOrAdd(
         queueName,
         static (name, conn) => new Lazy<Task<RabbitMqProducer>>(() => RabbitMqProducer.CreateAsync(conn, name)),
         connection);

      try
      {
         return await entry.Value.WaitAsync(cancellationToken);
      }
      catch when (entry.Value.IsFaulted)
      {
         // Don't cache failures (e.g. broker briefly unavailable); the next call retries.
         _producers.TryRemove(KeyValuePair.Create(queueName, entry));
         throw;
      }
   }

   public async ValueTask DisposeAsync()
   {
      foreach (var entry in _producers.Values)
      {
         if (entry is { IsValueCreated: true, Value.IsCompletedSuccessfully: true })
         {
            await entry.Value.Result.DisposeAsync();
         }
      }

      _producers.Clear();
   }
}
