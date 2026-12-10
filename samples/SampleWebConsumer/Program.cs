using SampleWebConsumer;

var builder = WebApplication.CreateBuilder(args);
var config = builder.Configuration;

builder.AddServiceDefaults();

builder
   .AddRabbitMqConsumer<TestConsumer>(config.GetSection(nameof(TestConsumer)), connectionName: "messaging")
   .AddRabbitMqConsumer<TestConsumer2>(config.GetSection(nameof(TestConsumer2)), connectionName: "messaging");

var app = builder.Build();

app.MapDefaultEndpoints();

app.Run();
