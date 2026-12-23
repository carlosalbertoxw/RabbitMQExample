# 07 · SaveWithReply

El Producer envía un pedido y **espera a saber si se guardó**. El Consumer lo guarda en SQLite dentro de una transacción y responde siempre: con un "guardado" o con el motivo del error.

```
Producer ──► [save_orders] ──► Consumer ──► SQLite (commit o rollback)
   ▲                              │
   └── [save_orders.reply.<id>] ◄─┘
       { "saved": false, "message": "no hay inventario suficiente..." }
```

Usa el patrón de petición y respuesta del [ejemplo 05](../05-Rpc/README.md) y las confirmaciones e idempotencia del [06](../06-ReliableMessaging/README.md).

## Ejecutar

```bash
dotnet run --project 07-SaveWithReply/Consumer
```

```bash
dotnet run --project 07-SaveWithReply/Producer -- teclado:1 monitor:999 impresora:1
```

```
[Producer] teclado x1 -> GUARDADO: pedido registrado
[Producer] monitor x999 -> NO GUARDADO: no hay inventario suficiente de "monitor"
[Producer] impresora x1 -> NO GUARDADO: el producto "impresora" no existe
```

Cada argumento es un pedido `producto:cantidad`. El inventario inicial es de 10 teclados, 10 mouse y 2 monitores. El Producer termina con código de salida `0` si todo se guardó y `1` si no.

La base de datos es `orders.db`, junto al ejecutable del Consumer, que muestra la ruta al arrancar. Bórrala con el Consumer detenido para empezar de cero, o usa otra con la variable de entorno `ORDERS_DB`.

## Cómo funciona

1. El Producer publica el pedido con `ReplyTo` (su cola de respuestas), `CorrelationId` (identifica el intento) y `MessageId` (identifica el pedido).
2. El Consumer abre una transacción, inserta el pedido y descuenta el inventario. Si algo falla, el **rollback** deshace las dos escrituras.
3. Un `try/catch` convierte cualquier fallo en una respuesta `Saved = false`, y el Consumer la publica en la cola `ReplyTo`.
4. El ack va al final, después de responder.

La transacción es de la base de datos, no de RabbitMQ. Las transacciones propias de RabbitMQ (`TxSelect`, `TxCommit`) solo cubren mensajes: no pueden deshacer lo que se escribió en SQLite.

## Los tres resultados posibles

| Resultado | Cuándo | Qué puede hacer el Producer |
|-----------|--------|-----------------------------|
| `GUARDADO` | El Consumer hizo commit y lo confirmó | Continuar |
| `NO GUARDADO` | El Consumer respondió con un error, o la cola no existe | Corregir el pedido o enviarlo de nuevo |
| `SIN CONFIRMAR` | No llegó respuesta tras 3 intentos de 5 s | Comprobarlo antes de reenviarlo: **no se sabe** si se guardó |

El tercero es inevitable: si el Consumer se apaga o pierde la conexión, no puede avisar de su propio fallo. Pudo ocurrir antes de guardar o justo después.

Por eso el Producer reintenta con el **mismo `MessageId`**, que es la clave primaria de la tabla `orders`. Si el pedido ya estaba guardado, el Consumer lo reconoce, no descuenta el inventario otra vez y responde "ya estaba guardado". Cada intento caduca a los 5 s (`Expiration`), para que RabbitMQ no entregue un pedido que el Producer ya dio por no confirmado.

## Experimentos

1. **Respuesta perdida.** Arranca el Consumer con `-- --lose-first-reply`: guarda el primer pedido, pero no responde. El Producer reintenta a los 5 s y recibe "ya estaba guardado".
2. **Consumer apagado.** Detén el Consumer y envía un pedido: tras 3 intentos aparece `SIN CONFIRMAR`.
3. **Sin cola.** Borra la cola `save_orders` desde http://localhost:15672 y envía un pedido con el Consumer detenido: falla de inmediato, sin esperar.
4. **Fallo inesperado.** Bloquea la base de datos desde otro programa (por ejemplo, con `BEGIN IMMEDIATE` en la consola `sqlite3`) y envía un pedido: a los 2 s el Producer recibe "error interno al guardar" y el detalle queda en el log del Consumer.
5. **Reiniciar el broker.** Envía muchos pedidos y ejecuta `docker compose restart rabbitmq` a la mitad: ambos reconectan solos y continúan. Si el reinicio dura más que los 3 intentos, el pedido en curso queda `SIN CONFIRMAR`, aunque puede que sí se haya guardado.

## Qué faltaría para producción

- Decidir qué hacer con los pedidos `SIN CONFIRMAR`: por ejemplo, guardar el `MessageId` en el Producer para poder reintentarlos más tarde.
- Una cola de mensajes muertos y reintentos diferidos para los fallos pasajeros, como en el ejemplo 06.
- Si el Producer no necesita el resultado al momento, el flujo asíncrono del ejemplo 06 lo acopla menos al Consumer.
