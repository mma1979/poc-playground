using SignalrBackend.Hubs;
using SignalrBackend.Services;

var builder = WebApplication.CreateBuilder(args);

builder.Services.Configure<KafkaOptions>(
    builder.Configuration.GetSection("Kafka"));

builder.Services.AddSignalR();
builder.Services.AddControllers();

builder.Services.AddSingleton<KafkaProducer>();
builder.Services.AddHostedService<KafkaConsumerService>();

builder.Services.AddOpenApi();
builder.Services.AddHealthChecks();
builder.Services.AddLogging();
var app = builder.Build();

// Configure the HTTP request pipeline.
if (app.Environment.IsDevelopment())
{
    app.MapOpenApi();
}

app.UseCors(o=>o.AllowAnyOrigin()
    .AllowAnyHeader()
    .AllowAnyMethod());

app.MapControllers();
app.MapHub<KafkaHub>("/kafkaHub");
app.UseHealthChecks("/health");
app.Run();
