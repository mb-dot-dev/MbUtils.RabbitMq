using MbUtils.RabbitMq.Consumer;
using MbUtils.RabbitMq.Consumer.Configuration;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using RabbitMQ.Client;

namespace Microsoft.Extensions.Hosting;

/// <summary>Registration of RabbitMQ consumers.</summary>
public static class ConsumerHostedServiceExtensions
{
   extension(IHostApplicationBuilder builder)
   {
      /// <summary>
      /// Runs <typeparamref name="TConsumer"/> as a hosted service that consumes the queue named in
      /// <paramref name="consumerConfiguration"/>, over the Aspire RabbitMQ connection named <paramref name="connectionName"/>.
      /// </summary>
      /// <param name="consumerConfiguration">Section bound to <see cref="RabbitMqConfiguration{TConsumer}"/>.</param>
      /// <param name="connectionName">The Aspire connection name (its connection string is <c>ConnectionStrings:{connectionName}</c>).</param>
      public IHostApplicationBuilder AddRabbitMqConsumer<TConsumer>(IConfiguration consumerConfiguration, string connectionName)
         where TConsumer : class, IMessageConsumer
      {
         ArgumentNullException.ThrowIfNull(builder);
         ArgumentNullException.ThrowIfNull(consumerConfiguration);
         ArgumentException.ThrowIfNullOrWhiteSpace(connectionName);

         // Several consumers usually share one connection; register it only once.
         if (!builder.Services.Any(d => d.IsKeyedService && d.ServiceType == typeof(IConnection) && Equals(d.ServiceKey, connectionName)))
         {
            builder.AddKeyedRabbitMQClient(connectionName);
         }

         builder.Services.AddOptions<RabbitMqConfiguration<TConsumer>>()
            .Bind(consumerConfiguration)
            .Validate(c => !string.IsNullOrWhiteSpace(c.QueueName), $"{typeof(TConsumer).Name}: QueueName is required.")
            .Validate(c => c.PrefetchCount > 0, $"{typeof(TConsumer).Name}: PrefetchCount must be at least 1.")
            .ValidateOnStart();

         builder.Services.TryAddScoped<TConsumer>();
         builder.Services.AddHostedService(sp => ActivatorUtilities.CreateInstance<ConsumerHostedService<TConsumer>>(
            sp, sp.GetRequiredKeyedService<IConnection>(connectionName)));

         return builder;
      }
   }
}
