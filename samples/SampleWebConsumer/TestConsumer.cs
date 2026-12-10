using System.Text;
using MbUtils.RabbitMq.Consumer;

namespace SampleWebConsumer;

public class TestConsumer(ILogger<TestConsumer> logger) : IMessageConsumer
{
   public Task<ConsumeResult> OnMessageAsync(ReadOnlyMemory<byte> message, CancellationToken cancellationToken)
   {
      logger.LogInformation("Message received: '{Message}'", Encoding.UTF8.GetString(message.Span));
      return Task.FromResult<ConsumeResult>(new ConsumeResult.Ack());
   }
}
