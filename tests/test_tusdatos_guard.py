"""(2026-12-11) Guard ADMIN del router /tusdatos: antes TODO el wrapper de la
API comercial de TusDatos era público — cualquiera podía emitir API tokens de
la cuenta (POST /tusdatos/token), usar el proxy passthrough con nuestras
credenciales Basic (ANY /tusdatos/proxy/{ruta}) y lanzar consultas pagadas.
"""
import unittest
from unittest.mock import patch

from bson import ObjectId
from fastapi.testclient import TestClient

from rutas import tusdatos, baseusuarios
from rutas.baseusuarios import _crear_token_baseusuario


class FakeColeccion:
    def __init__(self, documentos):
        self.documents = documentos

    def find_one(self, query=None, *a, **k):
        if query is None:
            return self.documents[0] if self.documents else None
        for d in self.documents:
            if all(d.get(k2) == v for k2, v in query.items()):
                return d
        return None

CUENTA_ADMIN = {"_id": ObjectId(), "usuario": "ADMIN ROOT", "nombre": "Admin Root",
                "perfil": "ADMIN", "regional": "TODOS", "correo": "root@test.com",
                "clientes": ["KABI"], "activo": True}
CUENTA_OPERATIVO = {"_id": ObjectId(), "usuario": "PEDRO OPERATIVO", "nombre": "Pedro Operativo",
                    "perfil": "OPERATIVO", "regional": "BOGOTA", "correo": "pedro@test.com",
                    "clientes": ["KABI"], "activo": True}


class TusDatosGuardTests(unittest.TestCase):
    def setUp(self):
        from fastapi import FastAPI
        app = FastAPI()
        app.include_router(tusdatos.ruta_tusdatos)
        self.client = TestClient(app, raise_server_exceptions=False)

    def test_sin_token_rechazado(self):
        r = self.client.get("/tusdatos/health")
        self.assertEqual(r.status_code, 401)

    def test_token_no_admin_rechazado(self):
        # La dependencia resuelve el usuario en baseusuarios.coleccion_usuarios:
        # se parchea para que el token del OPERATIVO exista (y NO toque Mongo real).
        with patch.object(baseusuarios, "coleccion_usuarios",
                          FakeColeccion([dict(CUENTA_OPERATIVO)])):
            r = self.client.get(
                "/tusdatos/health",
                headers={"Authorization": f"Bearer {_crear_token_baseusuario(CUENTA_OPERATIVO)}"},
            )
        # El guard corre ANTES de la lógica del endpoint: 403 sin tocar la red.
        self.assertEqual(r.status_code, 403)

    def test_proxy_sin_token_rechazado(self):
        """El passthrough con credenciales de la empresa ya no es público."""
        r = self.client.post("/tusdatos/proxy/api/v1/batches", json={"x": 1})
        self.assertEqual(r.status_code, 401)

    def test_emision_de_token_sin_auth_rechazada(self):
        r = self.client.post("/tusdatos/token")
        self.assertEqual(r.status_code, 401)


if __name__ == "__main__":
    unittest.main()
