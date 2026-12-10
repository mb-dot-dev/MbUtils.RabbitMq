using MbUtils.RabbitMq.Producer;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using RabbitMQ.Client;

namespace Microsoft.Extensions.DependencyInjection;

/// <summary>Registration of the RabbitMQ message producer.</summary>
public static class MessageProducerServiceExtensions
{
   extension(IHostApplicationBuilder builder)
   {
      /// <summary>
      /// Registers an <see cref="IMessageProducerFactory"/> that publishes over the Aspire RabbitMQ
      /// connection named <paramref name="connectionName"/>.
      /// </summary>
      /// <remarks>
      /// The factory is registered as a keyed service under <paramref name="connectionName"/>. The first
      /// connection registered is also available as the unkeyed <see cref="IMessageProducerFactory"/>.
      /// </remarks>
      public IHostApplicationBuilder AddRabbitMqMessageProducer(string connectionName)
      {
         ArgumentNullException.ThrowIfNull(builder);
         ArgumentException.ThrowIfNullOrWhiteSpace(connectionName);

         if (!builder.Services.Any(d => d.IsKeyedService && d.ServiceType == typeof(IConnection) && Equals(d.ServiceKey, connectionName)))
         {
            builder.AddKeyedRabbitMQClient(connectionName);
         }

         builder.Services.TryAddKeyedSingleton<IMessageProducerFactory>(
            connectionName,
            static (sp, key) => new RabbitMqProducerFactory(sp.GetRequiredKeyedService<IConnection>(key)));
         builder.Services.TryAddSingleton(
            sp => sp.GetRequiredKeyedService<IMessageProducerFactory>(connectionName));

         return builder;
      }
   }
}
