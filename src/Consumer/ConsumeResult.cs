namespace MbUtils.RabbitMq.Consumer;

/// <summary>How a consumed message is settled with the broker.</summary>
public union ConsumeResult(ConsumeResult.Ack, ConsumeResult.Requeue, ConsumeResult.Reject)
{
   /// <summary>Processed successfully; remove the message from the queue.</summary>
   public sealed record Ack;

   /// <summary>Could not be processed now (transient failure); put the message back on the queue.</summary>
   public sealed record Requeue;

   /// <summary>
   /// Can never be processed (poison message); drop it, or dead-letter it if the queue has a dead-letter exchange.
   /// </summary>
   /// <param name="Reason">Optional reason, written to the log.</param>
   public sealed record Reject(string? Reason = null);
}
