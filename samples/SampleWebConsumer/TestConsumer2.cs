using System.Text;
using MbUtils.RabbitMq.Consumer;

namespace SampleWebConsumer;

/// <summary>Shows every outcome: send "poison" to reject a message, "later" to requeue it once.</summary>
public class TestConsumer2(ILogger<TestConsumer2> logger) : IMessageConsumer
{
   private static int _requeued;

   public async Task<ConsumeResult> OnMessageAsync(ReadOnlyMemory<byte> message, CancellationToken cancellationToken)
   {
      var text = Encoding.UTF8.GetString(message.Span);
      logger.LogInformation("TestConsumer2, Message received: '{Message}'", text);

      await Task.Delay(TimeSpan.FromMilliseconds(100), cancellationToken); // simulated work

      return text switch
      {
         "poison" => new ConsumeResult.Reject("message is not processable"),
         "later" when Interlocked.Exchange(ref _requeued, 1) == 0 => new ConsumeResult.Requeue(),
         _ => new ConsumeResult.Ack(),
      };
   }
}
