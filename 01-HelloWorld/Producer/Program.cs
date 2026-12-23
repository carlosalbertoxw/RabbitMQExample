using System.Text;
using RabbitMQ.Client;

const string QueueName = "hello";

var factory = new ConnectionFactory
{
    HostName = Environment.GetEnvironmentVariable("RABBITMQ_HOST") ?? "localhost",
    Port = int.TryParse(Environment.GetEnvironmentVariable("RABBITMQ_PORT"), out var port) ? port : 5672,
    UserName = Environment.GetEnvironmentVariable("RABBITMQ_USER") ?? "guest",
    Password = Environment.GetEnvironmentVariable("RABBITMQ_PASS") ?? "guest",
    // Nombre con el que aparece la conexión en la pestaña "Connections" de la interfaz web.
    ClientProvidedName = "01-hello-world-producer"
};

Console.WriteLine($"[Producer] Conectando a RabbitMQ en {factory.HostName}:{factory.Port} ...");

await using var connection = await factory.CreateConnectionAsync();
await using var channel = await connection.CreateChannelAsync();

// Declarar la cola es idempotente: la crea si no existe, no hace nada si ya existe.
// Producer y Consumer la declaran para que no importe cuál arranca primero.
// durable: true porque RabbitMQ 4.x ya no permite por defecto colas transitorias no exclusivas.
await channel.QueueDeclareAsync(
    queue: QueueName,
    durable: true,
    exclusive: false,
    autoDelete: false,
    arguments: null);

Console.WriteLine("[Producer] Conectado.");

if (args.Length > 0)
{
    // Modo un solo mensaje: dotnet run -- "mi mensaje"
    await SendAsync(string.Join(' ', args));
}
else
{
    // Modo interactivo: cada línea escrita se envía como un mensaje.
    Console.WriteLine("[Producer] Escribe un mensaje y presiona Enter para enviarlo.");
    Console.WriteLine("[Producer] Línea vacía o Ctrl+C para salir.");

    // Ctrl+C cancela la espera de la siguiente línea en lugar de matar el proceso,
    // así los "await using" de arriba cierran la conexión limpiamente.
    using var cts = new CancellationTokenSource();
    Console.CancelKeyPress += (_, e) =>
    {
        e.Cancel = true;
        cts.Cancel();
    };

    while (await ReadLineAsync(cts.Token) is { Length: > 0 } line)
    {
        await SendAsync(line);
    }
}

Console.WriteLine("[Producer] Fin.");

async Task SendAsync(string message)
{
    var body = Encoding.UTF8.GetBytes(message);
    await channel.BasicPublishAsync(exchange: string.Empty, routingKey: QueueName, body: body);
    Console.WriteLine($"[Producer] Enviado: \"{message}\"");
}

// Console.ReadLine no acepta un CancellationToken; WaitAsync deja de esperarla al cancelar.
static async Task<string?> ReadLineAsync(CancellationToken cancellationToken)
{
    try
    {
        return await Task.Run(Console.ReadLine, CancellationToken.None).WaitAsync(cancellationToken);
    }
    catch (OperationCanceledException)
    {
        return null;
    }
}
