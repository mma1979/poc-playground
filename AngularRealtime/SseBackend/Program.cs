using SseBackend.Services;

var builder = WebApplication.CreateBuilder(args);

builder.Services.Configure<KafkaOptions>(
    builder.Configuration.GetSection("Kafka"));

builder.Services.AddSingleton<KafkaProducer>();
builder.Services.AddHostedService<KafkaConsumerService>();
builder.Services.AddControllers();


builder.Services.AddHealthChecks();
builder.Services.AddLogging();

var app = builder.Build();

app.UseCors(o=>o.AllowAnyOrigin()
    .AllowAnyHeader()
    .AllowAnyMethod());
app.MapControllers();
app.UseHealthChecks("/health");
app.Run();