using System.Text.Json;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;
using SaveWithReply.Consumer;

// Guarda pedidos en SQLite y le avisa al Producer, en ambos casos, si se guardaron o no.
// Uso: dotnet run   (con --lose-first-reply no responde al primer pedido que guarda, para probar los reintentos)
const string QueueName = "save_orders";
var loseNextReply = args.Contains("--lose-first-reply");
var jsonOptions = new JsonSerializerOptions(JsonSerializerDefaults.Web);

var factory = new ConnectionFactory
{
    HostName = Environment.GetEnvironmentVariable("RABBITMQ_HOST") ?? "localhost",
    Port = int.TryParse(Environment.GetEnvironmentVariable("RABBITMQ_PORT"), out var port) ? port : 5672,
    UserName = Environment.GetEnvironmentVariable("RABBITMQ_USER") ?? "guest",
    Password = Environment.GetEnvironmentVariable("RABBITMQ_PASS") ?? "guest",
    ClientProvidedName = $"07-save-consumer-{Environment.ProcessId}"
};

// Por defecto, la base de datos se crea junto al ejecutable (bin/...), que está en .gitignore.
var databasePath = Path.GetFullPath(
    Environment.GetEnvironmentVariable("ORDERS_DB") ?? Path.Combine(AppContext.BaseDirectory, "orders.db"));
var store = new OrderStore(databasePath);
store.Initialize();
Console.WriteLine($"[Consumer] Base de datos: {databasePath}");

Console.WriteLine($"[Consumer] Conectando a RabbitMQ en {factory.HostName}:{factory.Port} ...");

await using var connection = await ConnectWithRetryAsync(factory);
await using var channel = await connection.CreateChannelAsync();

// Solo el Consumer declara la cola: si nunca arrancó, el Producer se entera de inmediato (PublishReturnException).
await channel.QueueDeclareAsync(queue: QueueName, durable: true, exclusive: false, autoDelete: false, arguments: null);
await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: 1, global: false);

var consumer = new AsyncEventingBasicConsumer(channel);
consumer.ReceivedAsync += async (_, ea) =>
{
    var request = ea.BasicProperties;

    // 1. Intentar guardar. TrySave nunca lanza: convierte cualquier fallo en un resultado con Saved = false.
    var result = TrySave(request.MessageId, ea.Body);
    Console.WriteLine($"[Consumer] Pedido {request.MessageId}: {(result.Saved ? "GUARDADO" : "NO GUARDADO")}, {result.Message}");

    // 2. Avisar al Producer, tanto si se guardó como si no.
    if (loseNextReply && result.Saved)
    {
        loseNextReply = false;
        Console.WriteLine("[Consumer] Respuesta omitida a propósito (--lose-first-reply)");
    }
    else if (string.IsNullOrEmpty(request.ReplyTo))
    {
        Console.WriteLine("[Consumer] El mensaje no indica ReplyTo; no hay a quién avisar.");
    }
    else
    {
        await channel.BasicPublishAsync(
            exchange: string.Empty,
            routingKey: request.ReplyTo,
            mandatory: false,
            basicProperties: new BasicProperties
            {
                CorrelationId = request.CorrelationId,
                ContentType = "application/json"
            },
            body: JsonSerializer.SerializeToUtf8Bytes(result, jsonOptions));
    }

    // 3. El ack va al final. Si el Consumer muere antes, RabbitMQ reentrega el mensaje y, si ya estaba
    //    guardado, el MessageId evita guardarlo dos veces. También se hace ack cuando no se guardó:
    //    el Producer ya tiene el error y es quien decide si lo vuelve a enviar.
    await channel.BasicAckAsync(ea.DeliveryTag, multiple: false);
};

await channel.BasicConsumeAsync(queue: QueueName, autoAck: false, consumer: consumer);

Console.WriteLine($"[Consumer] Esperando pedidos en \"{QueueName}\". Presiona Ctrl+C para salir.");

var exit = new TaskCompletionSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    exit.TrySetResult();
};
await exit.Task;

Console.WriteLine("[Consumer] Fin.");

SaveResult TrySave(string? messageId, ReadOnlyMemory<byte> body)
{
    try
    {
        if (string.IsNullOrEmpty(messageId))
        {
            throw new OrderRejectedException("el mensaje no tiene MessageId");
        }

        var order = JsonSerializer.Deserialize<Order>(body.Span, jsonOptions);
        if (order is null || string.IsNullOrWhiteSpace(order.Product))
        {
            throw new OrderRejectedException("el pedido no indica el producto");
        }

        if (order.Quantity <= 0)
        {
            throw new OrderRejectedException($"la cantidad debe ser mayor que cero y llegó {order.Quantity}");
        }

        return store.Save(messageId, order)
            ? new SaveResult(true, "pedido registrado")
            : new SaveResult(true, "ya estaba guardado de un intento anterior");
    }
    catch (OrderRejectedException ex)
    {
        return new SaveResult(false, ex.Message);
    }
    catch (JsonException)
    {
        return new SaveResult(false, "el mensaje no es un JSON válido");
    }
    catch (Exception ex)
    {
        // Fallo inesperado (base de datos bloqueada, disco lleno...). El detalle se queda en el log del Consumer;
        // al Producer solo se le dice que no se guardó, sin exponerle datos internos.
        Console.WriteLine($"[Consumer] Error inesperado al guardar: {ex}");
        return new SaveResult(false, "error interno al guardar");
    }
}

// RabbitMQ puede tardar unos segundos en estar listo tras "docker compose up",
// así que reintentamos con espera exponencial (1, 2, 4, 8 y 16 s) antes de rendirnos.
// Un usuario o contraseña incorrectos no se arreglan esperando, así que ese error no se reintenta.
static async Task<IConnection> ConnectWithRetryAsync(ConnectionFactory factory, int attempts = 6)
{
    for (var i = 1; ; i++)
    {
        try
        {
            return await factory.CreateConnectionAsync();
        }
        catch (BrokerUnreachableException ex) when (i < attempts && ex.InnerException is not AuthenticationFailureException)
        {
            var delay = TimeSpan.FromSeconds(Math.Pow(2, i - 1));
            Console.WriteLine($"[Consumer] Intento {i}/{attempts} falló ({ex.Message}). Reintentando en {delay.TotalSeconds} s...");
            await Task.Delay(delay);
        }
    }
}
