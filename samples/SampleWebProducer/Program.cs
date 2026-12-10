using System.Text;
using MbUtils.RabbitMq.Producer;

var builder = WebApplication.CreateBuilder(args);

builder.AddServiceDefaults();
builder.AddRabbitMqMessageProducer(connectionName: "messaging");

builder.Services.AddOpenApi();

var app = builder.Build();

if (app.Environment.IsDevelopment())
{
   app.MapOpenApi();
}

app.MapDefaultEndpoints();

app.MapGet("/produce/{queueName}/{textMessage}", async Task<IResult> (
   string queueName,
   string textMessage,
   IMessageProducerFactory messageProducerFactory,
   CancellationToken cancellationToken) =>
{
   var producer = await messageProducerFactory.CreateAsync(queueName, cancellationToken);
   var result = await producer.ProduceAsync(Encoding.UTF8.GetBytes(textMessage), cancellationToken);

   return result switch
   {
      PublishResult.Confirmed => TypedResults.Ok($"Message '{textMessage}' sent to {queueName}"),
      PublishResult.Nacked => TypedResults.Problem("The broker refused the message.", statusCode: StatusCodes.Status503ServiceUnavailable),
      PublishResult.Returned(var code, var text) => TypedResults.Problem($"The message could not be routed: {code} {text}", statusCode: StatusCodes.Status502BadGateway),
   };
});

app.Run();
