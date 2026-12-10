# MbUtils.RabbitMq

Bootstrap libraries for applications using RabbitMQ messaging, built on [Aspire's RabbitMQ client integration](https://aspire.dev/integrations/messaging/rabbitmq/) and RabbitMQ.Client 7.

| Package | Purpose |
| --- | --- |
| `MbUtils.RabbitMq.Consumer` | Runs message handlers as hosted services |
| `MbUtils.RabbitMq.Producer` | Publishes messages with publisher confirms |
| `MbUtils.RabbitMq.Producer.Abstractions` | `IMessageProducer` / `IMessageProducerFactory` / `PublishResult` only |

Requires .NET 11 (the result types are C# 15 union types).

The connection string is read from `ConnectionStrings:{connectionName}`, so `WithReference(rabbitmq)` in an Aspire AppHost wires it up automatically.

## Consumer

```csharp
builder.AddRabbitMqConsumer<OrderConsumer>(builder.Configuration.GetSection("OrderConsumer"), connectionName: "messaging");
```

```json
"OrderConsumer": { "QueueName": "orders", "PrefetchCount": 10 }
```

```csharp
public class OrderConsumer(IOrderService orders) : IMessageConsumer
{
   public async Task<ConsumeResult> OnMessageAsync(ReadOnlyMemory<byte> message, CancellationToken cancellationToken)
   {
      if (!Order.TryParse(message.Span, out var order))
         return new ConsumeResult.Reject("malformed order");   // dropped, or dead-lettered if the queue has a DLX

      if (!await orders.TrySaveAsync(order, cancellationToken))
         return new ConsumeResult.Requeue();                  // try again later

      return new ConsumeResult.Ack();
   }
}
```

- The queue is declared durable on start. `QueueName` is required, and `PrefetchCount` defaults to 1.
- Each message is handled in its own DI scope.
- If the handler throws, the message is rejected (not requeued), so a poison message can't loop forever. If the host is shutting down, the message is requeued instead.
- `message` is only valid until the handler's task completes. Call `ToArray()` if you need to keep it.

## Producer

```csharp
builder.AddRabbitMqMessageProducer(connectionName: "messaging");
```

```csharp
var producer = await producerFactory.CreateAsync("orders", cancellationToken);
var result = await producer.ProduceAsync(body, cancellationToken);

return result switch
{
   PublishResult.Confirmed => Results.Accepted(),
   PublishResult.Nacked => Results.StatusCode(503),
   PublishResult.Returned(var code, var text) => Results.Problem($"{code} {text}"),
};
```

- Messages are persistent and published with publisher confirms, so `ProduceAsync` completes once the broker has taken responsibility for the message.
- Producers are cached per queue and owned by the factory. Don't dispose them.
- The factory is also registered as a keyed service under the connection name, for apps that talk to more than one broker.

## Upgrading from 9.x

- The target is now .NET 11, with Aspire 17 and RabbitMQ.Client 7.
- `IMessageConsumer.OnMessageAsync(byte[])` is now `OnMessageAsync(ReadOnlyMemory<byte>, CancellationToken)` and returns a `ConsumeResult`. Return `new ConsumeResult.Ack()` to keep the old behaviour.
- `IMessageProducer.Produce(byte[])` is now `ProduceAsync(ReadOnlyMemory<byte>, CancellationToken)` and returns a `PublishResult`.
- `IMessageProducerFactory.Create` is now `CreateAsync`. The factory is no longer `IDisposable`, because the container owns it.
- The RabbitMQ `IConnection` is now registered as a keyed service under the connection name, not as an unkeyed singleton.
- The unused `MbUtils.RabbitMq.Producer.Configuration.RabbitMqConfiguration` class was removed.

## Tests

`test/MbUtils.RabbitMq.IntegrationTests` runs the producer and consumer against a real RabbitMQ broker that Testcontainers starts. You need Docker running.

```sh
dotnet test
```

## Samples

Run the file-based Aspire AppHost from the repo root with `aspire run` (or `dotnet run apphost.cs`). It starts RabbitMQ, a consumer and a producer. See `samples/SampleWebProducer/SampleWebProducer.http`; the `poison` and `later` messages on `web2` show the reject and requeue paths.
