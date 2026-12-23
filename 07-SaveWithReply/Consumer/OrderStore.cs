using Microsoft.Data.Sqlite;

namespace SaveWithReply.Consumer;

// El pedido no se puede guardar por un motivo que el Producer puede entender. Su mensaje se le envía tal cual.
internal sealed class OrderRejectedException(string message) : Exception(message);

// Guarda los pedidos en SQLite. Cada pedido son dos escrituras (registrarlo y descontar el inventario)
// dentro de una transacción: o se guardan las dos o ninguna.
internal sealed class OrderStore(string path)
{
    // Código extendido de SQLite para una restricción CHECK incumplida (SQLITE_CONSTRAINT_CHECK).
    private const int CheckConstraintFailed = 275;

    private readonly string connectionString = new SqliteConnectionStringBuilder
    {
        DataSource = path,
        // Si otro proceso tiene bloqueada la base de datos, se espera 2 s como máximo. Debe ser menor que el
        // plazo del Producer (5 s), para que le llegue el aviso de error antes de que deje de esperar.
        DefaultTimeout = 2
    }.ToString();

    public void Initialize()
    {
        using var connection = Open();
        using var command = connection.CreateCommand();
        command.CommandText = """
            CREATE TABLE IF NOT EXISTS products (
                name  TEXT PRIMARY KEY,
                stock INTEGER NOT NULL CHECK (stock >= 0)
            );
            CREATE TABLE IF NOT EXISTS orders (
                message_id TEXT PRIMARY KEY,
                product    TEXT NOT NULL,
                quantity   INTEGER NOT NULL
            );
            INSERT OR IGNORE INTO products (name, stock) VALUES ('teclado', 10), ('mouse', 10), ('monitor', 2);
            """;
        command.ExecuteNonQuery();
    }

    // Devuelve true si guardó el pedido y false si ya estaba guardado. Si no se puede guardar, lanza una excepción.
    public bool Save(string messageId, Order order)
    {
        using var connection = Open();

        // Si se sale de este método sin llegar a Commit, por la excepción que sea, Dispose hace rollback.
        using var transaction = connection.BeginTransaction();

        // El message_id es la clave primaria: si el Producer reintenta un pedido que ya se guardó,
        // no se inserta otra vez ni se vuelve a descontar el inventario.
        var inserted = Execute(connection, transaction,
            "INSERT INTO orders (message_id, product, quantity) VALUES ($id, $product, $quantity) ON CONFLICT (message_id) DO NOTHING",
            ("$id", messageId), ("$product", order.Product), ("$quantity", order.Quantity));
        if (inserted == 0)
        {
            return false;
        }

        // En este punto el pedido ya está insertado. Si falla lo que sigue, el rollback también lo deshace.
        try
        {
            var updated = Execute(connection, transaction,
                "UPDATE products SET stock = stock - $quantity WHERE name = $product",
                ("$product", order.Product), ("$quantity", order.Quantity));
            if (updated == 0)
            {
                throw new OrderRejectedException($"el producto \"{order.Product}\" no existe");
            }
        }
        catch (SqliteException ex) when (ex.SqliteExtendedErrorCode == CheckConstraintFailed)
        {
            throw new OrderRejectedException($"no hay inventario suficiente de \"{order.Product}\"");
        }

        transaction.Commit();
        return true;
    }

    private SqliteConnection Open()
    {
        var connection = new SqliteConnection(connectionString);
        connection.Open();
        return connection;
    }

    private static int Execute(SqliteConnection connection, SqliteTransaction transaction, string sql,
        params (string Name, object Value)[] parameters)
    {
        using var command = connection.CreateCommand();
        command.Transaction = transaction;
        command.CommandText = sql;
        foreach (var (name, value) in parameters)
        {
            command.Parameters.AddWithValue(name, value);
        }

        return command.ExecuteNonQuery();
    }
}
