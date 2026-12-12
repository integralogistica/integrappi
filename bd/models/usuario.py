def modelo_usuario(usuario) -> dict:
    return {
        "id": str(usuario["_id"]),
        "nombre": usuario["nombre"],
        "email": usuario["email"],
        "tenedor": usuario["tenedor"],
        "telefono": usuario["telefono"],
        # (2026-12-11) La clave (hash) NO viaja en las respuestas de la API.
        "rol": usuario.get("rol", "propietario")
    }

def modelo_usuarios(usuarios) -> list:
    return [modelo_usuario(usuario) for usuario in usuarios]
