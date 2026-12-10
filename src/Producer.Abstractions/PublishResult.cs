namespace MbUtils.RabbitMq.Producer;

/// <summary>What the broker did with a published message.</summary>
public union PublishResult(PublishResult.Confirmed, PublishResult.Nacked, PublishResult.Returned)
{
   /// <summary>The broker accepted the message and took responsibility for it.</summary>
   public sealed record Confirmed;

   /// <summary>The broker refused the message (e.g. an internal error or a queue length limit with reject-publish).</summary>
   public sealed record Nacked;

   /// <summary>The message could not be routed to any queue and was returned to the publisher.</summary>
   public sealed record Returned(ushort ReplyCode, string ReplyText);
}
