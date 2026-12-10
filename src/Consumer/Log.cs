using Microsoft.Extensions.Logging;

namespace MbUtils.RabbitMq.Consumer;

internal static partial class Log
{
   [LoggerMessage(LogLevel.Information, "Consuming queue [{QueueName}] with {Consumer}")]
   public static partial void Consuming(ILogger logger, string queueName, string consumer);

   [LoggerMessage(LogLevel.Information, "Stopped consuming queue [{QueueName}]")]
   public static partial void Stopped(ILogger logger, string queueName);

   [LoggerMessage(LogLevel.Error, "Consumer failed on message {DeliveryTag} from [{QueueName}]; rejecting it")]
   public static partial void ConsumerFailed(ILogger logger, Exception exception, string queueName, ulong deliveryTag);

   [LoggerMessage(LogLevel.Warning, "Rejected message {DeliveryTag} from [{QueueName}]: {Reason}")]
   public static partial void Rejected(ILogger logger, string queueName, ulong deliveryTag, string? reason);

   [LoggerMessage(LogLevel.Warning, "Could not settle message {DeliveryTag} from [{QueueName}]; the channel is closed, so the broker will redeliver it")]
   public static partial void SettleFailed(ILogger logger, Exception exception, string queueName, ulong deliveryTag);
}
