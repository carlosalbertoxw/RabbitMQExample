namespace SaveWithReply.Producer;

// Contratos de los mensajes. Viajan como JSON (camelCase) y el Consumer tiene su propia copia:
// los proyectos no comparten código, solo el formato.

// Petición: lo que se quiere guardar.
internal sealed record Order(string Product, int Quantity);

// Respuesta del Consumer: si se guardó o no, y por qué.
internal sealed record SaveResult(bool Saved, string Message);
