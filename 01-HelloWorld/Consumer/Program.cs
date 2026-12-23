using System.Text;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

const string QueueName = "hello";

var factory = new ConnectionFactory
{
    HostName = Environment.GetEnvironmentVariable("RABBITMQ_HOST") ?? "localhost",
    Port = int.TryParse(Environment.GetEnvironmentVariable("RABBITMQ_PORT"), out var port) ? port : 5672,
    UserName = Environment.GetEnvironmentVariable("RABBITMQ_USER") ?? "guest",
    Password = Environment.GetEnvironmentVariable("RABBITMQ_PASS") ?? "guest",
    // Nombre con el que aparece la conexión en la pestaña "Connections" de la interfaz web.
    ClientProvidedName = "01-hello-world-consumer"
};

Console.WriteLine($"[Consumer] Conectando a RabbitMQ en {factory.HostName}:{factory.Port} ...");

await using var connection = await factory.CreateConnectionAsync();
await using var channel = await connection.CreateChannelAsync();

// Misma declaración que en el Producer: idempotente, no importa quién arranca primero.
// durable: true porque RabbitMQ 4.x ya no permite por defecto colas transitorias no exclusivas.
await channel.QueueDeclareAsync(
    queue: QueueName,
    durable: true,
    exclusive: false,
    autoDelete: false,
    arguments: null);

var consumer = new AsyncEventingBasicConsumer(channel);
consumer.ReceivedAsync += (_, ea) =>
{
    var message = Encoding.UTF8.GetString(ea.Body.Span);
    Console.WriteLine($"[Consumer] Recibido: \"{message}\"");
    return Task.CompletedTask;
};

// autoAck: true -> RabbitMQ da el mensaje por procesado en cuanto lo entrega.
// Es lo más simple, pero si el proceso falla a medio camino el mensaje se pierde.
// El ejemplo 02-WorkQueues muestra la confirmación manual (ack), que lo evita.
await channel.BasicConsumeAsync(queue: QueueName, autoAck: true, consumer: consumer);

Console.WriteLine("[Consumer] Esperando mensajes. Presiona Ctrl+C para salir.");

var exit = new TaskCompletionSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true; // evitamos que el proceso muera de golpe para cerrar la conexión limpiamente
    exit.TrySetResult();
};
await exit.Task;

Console.WriteLine("[Consumer] Fin.");
