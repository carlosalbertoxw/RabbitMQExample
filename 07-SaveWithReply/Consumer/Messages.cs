namespace SaveWithReply.Consumer;

// Contratos de los mensajes. Viajan como JSON (camelCase) y el Producer tiene su propia copia:
// los proyectos no comparten código, solo el formato.

// Petición: lo que el Producer quiere guardar.
internal sealed record Order(string Product, int Quantity);

// Respuesta: si se guardó o no, y por qué.
internal sealed record SaveResult(bool Saved, string Message);
