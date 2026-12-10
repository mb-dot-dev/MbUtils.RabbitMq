#:property AspireUseCliBundle=true
#:package Aspire.Hosting.AppHost
#:package Aspire.Hosting.Dotnet
#:package Aspire.Hosting.RabbitMQ

var builder = DistributedApplication.CreateBuilder(args);

var messaging = builder.AddRabbitMQ("messaging")
   .WithLifetime(ContainerLifetime.Persistent)
   .WithManagementPlugin();

builder.AddDotnetProject("SampleWebConsumer", "samples/SampleWebConsumer/SampleWebConsumer.csproj")
   .WithReference(messaging)
   .WaitFor(messaging);

builder.AddDotnetProject("SampleWebProducer", "samples/SampleWebProducer/SampleWebProducer.csproj")
   .WithReference(messaging)
   .WaitFor(messaging);

builder.Build().Run();
