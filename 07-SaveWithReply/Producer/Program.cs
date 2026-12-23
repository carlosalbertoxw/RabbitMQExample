using System.Collections.Concurrent;
using System.Text.Json;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;
using SaveWithReply.Producer;

// Envía pedidos y espera a que el Consumer diga si los guardó.
// Uso: dotnet run -- teclado:2 monitor:999   (producto:cantidad; sin argumentos envía tres pedidos de ejemplo)
// Termina con código de salida 1 si algún pedido no quedó guardado o no se pudo confirmar.
const string RequestQueue = "save_orders";
const int MaxAttempts = 3;
var replyTimeout = TimeSpan.FromSeconds(5);
var jsonOptions = new JsonSerializerOptions(JsonSerializerDefaults.Web);

var orders = new List<Order>();
foreach (var arg in args.Length > 0 ? args : ["teclado:1", "monitor:999", "impresora:1"])
{
    var parts = arg.Split(':');
    if (parts.Length != 2 || !int.TryParse(parts[1], out var quantity))
    {
        Console.WriteLine($"[Producer] \"{arg}\" no tiene el formato producto:cantidad (por ejemplo, teclado:2)");
        return 1;
    }

    orders.Add(new Order(parts[0], quantity));
}

var factory = new ConnectionFactory
{
    HostName = Environment.GetEnvironmentVariable("RABBITMQ_HOST") ?? "localhost",
    Port = int.TryParse(Environment.GetEnvironmentVariable("RABBITMQ_PORT"), out var port) ? port : 5672,
    UserName = Environment.GetEnvironmentVariable("RABBITMQ_USER") ?? "guest",
    Password = Environment.GetEnvironmentVariable("RABBITMQ_PASS") ?? "guest",
    ClientProvidedName = "07-save-producer"
};

Console.WriteLine($"[Producer] Conectando a RabbitMQ en {factory.HostName}:{factory.Port} ...");

await using var connection = await ConnectWithRetryAsync(factory);

// Con las confirmaciones activas, BasicPublishAsync lanza una excepción si el mensaje no llegó a la cola.
// Eso cubre el tramo Producer -> RabbitMQ; la respuesta del Consumer cubre el resto.
await using var channel = await connection.CreateChannelAsync(
    new CreateChannelOptions(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true));

// Envíos que todavía esperan respuesta, indexados por su CorrelationId.
var pending = new ConcurrentDictionary<string, TaskCompletionSource<SaveResult>>();

// Cola de respuestas: temporal y exclusiva de este Producer. El nombre lo elegimos nosotros (en lugar del broker)
// para que siga siendo el mismo si la conexión se cae y se recupera.
var replyQueue = $"save_orders.reply.{Guid.NewGuid():N}";
await channel.QueueDeclareAsync(queue: replyQueue, durable: false, exclusive: true, autoDelete: true);

var replyConsumer = new AsyncEventingBasicConsumer(channel);
replyConsumer.ReceivedAsync += (_, ea) =>
{
    // Una respuesta sin envío pendiente llegó tarde (ese intento ya venció) y se ignora.
    if (ea.BasicProperties.CorrelationId is { } id
        && pending.TryGetValue(id, out var reply)
        && JsonSerializer.Deserialize<SaveResult>(ea.Body.Span, jsonOptions) is { } result)
    {
        reply.TrySetResult(result);
    }

    return Task.CompletedTask;
};
await channel.BasicConsumeAsync(queue: replyQueue, autoAck: true, consumer: replyConsumer);

Console.WriteLine("[Producer] Conectado.");

var allSaved = true;
foreach (var order in orders)
{
    var result = await SendAsync(order);
    allSaved &= result is { Saved: true };

    // Hay tres resultados posibles, no dos: sin respuesta no se puede afirmar ni que se guardó ni que no.
    var outcome = result switch
    {
        { Saved: true } => $"GUARDADO: {result.Message}",
        { Saved: false } => $"NO GUARDADO: {result.Message}",
        null => $"SIN CONFIRMAR: no hubo respuesta tras {MaxAttempts} intentos; no se sabe si se guardó"
    };
    Console.WriteLine($"[Producer] {order.Product} x{order.Quantity} -> {outcome}");
}

Console.WriteLine("[Producer] Fin.");
return allSaved ? 0 : 1;

// Envía el pedido y devuelve la respuesta del Consumer, o null si no llegó ninguna.
async Task<SaveResult?> SendAsync(Order order)
{
    // El MessageId identifica al pedido y se repite en cada intento: el Consumer lo usa para no guardarlo dos veces.
    var messageId = Guid.NewGuid().ToString("N");
    var body = JsonSerializer.SerializeToUtf8Bytes(order, jsonOptions);

    for (var attempt = 1; attempt <= MaxAttempts; attempt++)
    {
        // El CorrelationId identifica a este intento, para no confundir su respuesta con la de uno anterior.
        var correlationId = Guid.NewGuid().ToString("N");
        var reply = new TaskCompletionSource<SaveResult>(TaskCreationOptions.RunContinuationsAsynchronously);
        pending[correlationId] = reply;

        var properties = new BasicProperties
        {
            MessageId = messageId,
            CorrelationId = correlationId,
            ReplyTo = replyQueue,
            ContentType = "application/json",
            Persistent = true,
            // Si ningún Consumer lo recibe dentro del plazo, RabbitMQ lo descarta: así no se guarda
            // mucho después, cuando el Producer ya informó de que no hubo respuesta.
            Expiration = ((long)replyTimeout.TotalMilliseconds).ToString()
        };

        // Un solo plazo para publicar y recibir la respuesta.
        using var deadline = new CancellationTokenSource(replyTimeout);
        try
        {
            await channel.BasicPublishAsync(
                exchange: string.Empty,
                routingKey: RequestQueue,
                mandatory: true,
                basicProperties: properties,
                body: body,
                cancellationToken: deadline.Token);

            return await reply.Task.WaitAsync(deadline.Token);
        }
        catch (PublishReturnException) when (attempt == 1)
        {
            // El mensaje no entró en ninguna cola, así que es seguro que no se guardó.
            return new SaveResult(false, $"no existe la cola \"{RequestQueue}\". ¿Arrancaste el Consumer?");
        }
        catch (OperationCanceledException)
        {
            Console.WriteLine($"[Producer] Intento {attempt}/{MaxAttempts}: sin respuesta en {replyTimeout.TotalSeconds} s");
        }
        catch (Exception ex) when (ex is PublishException or AlreadyClosedException)
        {
            // RabbitMQ lo rechazó o se cayó la conexión. La espera da tiempo a la recuperación automática (cada 5 s).
            Console.WriteLine($"[Producer] Intento {attempt}/{MaxAttempts}: no se pudo publicar ({ex.Message})");
            if (attempt < MaxAttempts)
            {
                await Task.Delay(replyTimeout);
            }
        }
        finally
        {
            pending.TryRemove(correlationId, out _);
        }
    }

    return null;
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
            Console.WriteLine($"[Producer] Intento {i}/{attempts} falló ({ex.Message}). Reintentando en {delay.TotalSeconds} s...");
            await Task.Delay(delay);
        }
    }
}
