using System.Collections.Concurrent;
using System.Text;
using System.Threading.Channels;
using MbUtils.RabbitMq.Consumer;

namespace MbUtils.RabbitMq.IntegrationTests;

/// <summary>What the consumer under test does with each message; set by the test.</summary>
public sealed class ConsumerScript
{
   private readonly ConcurrentDictionary<string, int> _attempts = new();
   private readonly Channel<(string Text, int Attempt)> _received = Channel.CreateUnbounded<(string, int)>();

   /// <summary>Receives the message text and its 1-based attempt number.</summary>
   public Func<string, int, CancellationToken, Task<ConsumeResult>> Handle { get; set; } =
      (_, _, _) => Task.FromResult<ConsumeResult>(new ConsumeResult.Ack());

   internal int RecordAttempt(string text)
   {
      var attempt = _attempts.AddOrUpdate(text, 1, (_, n) => n + 1);
      _received.Writer.TryWrite((text, attempt));
      return attempt;
   }

   /// <summary>Waits for the next delivery (the handler has started, not necessarily finished).</summary>
   public async Task<(string Text, int Attempt)> NextDeliveryAsync(TimeSpan? timeout = null)
   {
      using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
      cts.CancelAfter(timeout ?? TimeSpan.FromSeconds(10));
      return await _received.Reader.ReadAsync(cts.Token);
   }

   /// <summary>Asserts nothing else is delivered within <paramref name="window"/>.</summary>
   public async Task AssertNoMoreDeliveriesAsync(TimeSpan window)
   {
      await Task.Delay(window, TestContext.Current.CancellationToken);
      Assert.False(_received.Reader.TryRead(out var extra), $"Unexpected delivery: {extra}");
   }
}

public sealed class ScriptedConsumer(ConsumerScript script) : IMessageConsumer
{
   public Task<ConsumeResult> OnMessageAsync(ReadOnlyMemory<byte> message, CancellationToken cancellationToken)
   {
      var text = Encoding.UTF8.GetString(message.Span);
      var attempt = script.RecordAttempt(text);
      return script.Handle(text, attempt, cancellationToken);
   }
}
