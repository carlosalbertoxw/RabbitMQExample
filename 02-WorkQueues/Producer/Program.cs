using System.Text;
using RabbitMQ.Client;

// Uso: dotnet run -- [cantidad de tareas]   (10 por defecto)
const string QueueName = "task_queue";

var count = 10;
if (args.Length > 0 && (!int.TryParse(args[0], out count) || count <= 0))
{
    Console.WriteLine($"[Producer] \"{args[0]}\" no es una cantidad válida: debe ser un entero mayor que cero");
    return 1;
}

var factory = new ConnectionFactory
{
    HostName = Environment.GetEnvironmentVariable("RABBITMQ_HOST") ?? "localhost",
    Port = int.TryParse(Environment.GetEnvironmentVariable("RABBITMQ_PORT"), out var port) ? port : 5672,
    UserName = Environment.GetEnvironmentVariable("RABBITMQ_USER") ?? "guest",
    Password = Environment.GetEnvironmentVariable("RABBITMQ_PASS") ?? "guest",
    ClientProvidedName = "02-work-queues-producer"
};

Console.WriteLine($"[Producer] Conectando a RabbitMQ en {factory.HostName}:{factory.Port} ...");

await using var connection = await factory.CreateConnectionAsync();
await using var channel = await connection.CreateChannelAsync();

// Cola durable: su definición sobrevive a un reinicio del broker.
await channel.QueueDeclareAsync(
    queue: QueueName,
    durable: true,
    exclusive: false,
    autoDelete: false,
    arguments: null);

// Persistent = true: RabbitMQ escribe el mensaje a disco, así que también sobrevive a un reinicio.
// Hace falta las dos cosas: una cola durable con mensajes no persistentes los pierde igual.
var properties = new BasicProperties { Persistent = true };

for (var i = 1; i <= count; i++)
{
    // Cada punto representa un segundo de "trabajo" que el Consumer simulará.
    var seconds = Random.Shared.Next(1, 5);
    var message = $"Tarea {i} {new string('.', seconds)}";

    await channel.BasicPublishAsync(
        exchange: string.Empty,
        routingKey: QueueName,
        mandatory: false,
        basicProperties: properties,
        body: Encoding.UTF8.GetBytes(message));

    Console.WriteLine($"[Producer] Enviada: \"{message}\"");
}

Console.WriteLine($"[Producer] {count} tareas encoladas. Fin.");
return 0;
