"""(2026-12-11) Guards de los routers operativos migrados a JWT: otros-costos,
cuentas-placa e indicadores-cliente. Antes la identidad era el parámetro
`usuario` que enviaba el cliente: cualquiera que supiera un nombre ADMIN
actuaba en su nombre (aprobar, pagar, leer datos bancarios...)."""
import unittest
from unittest.mock import patch

from bson import ObjectId
from fastapi import FastAPI
from fastapi.testclient import TestClient

from rutas import otros_costos, cuentas_placa, indicadores_cliente, baseusuarios
from rutas.baseusuarios import _crear_token_baseusuario
from tests.test_alta_seguridad import FakeColeccion

CUENTA_ADMIN = {"_id": ObjectId(), "usuario": "ADMIN.X", "perfil": "ADMIN",
                "nombre": "Admin", "regional": "TODOS", "activo": True,
                "clientes_aprobacion": []}
CUENTA_OPERATIVO = {"_id": ObjectId(), "usuario": "PEDRO.OPERATIVO", "perfil": "OPERATIVO",
                    "nombre": "Pedro", "regional": "BOGOTA", "activo": True,
                    "clientes_aprobacion": []}


def _cliente(router) -> TestClient:
    app = FastAPI()
    app.include_router(router)
    return TestClient(app, raise_server_exceptions=False)


class GuardOtrosCostos(unittest.TestCase):
    def setUp(self):
        self.client = _cliente(otros_costos.router)
        self._respaldo = baseusuarios.coleccion_usuarios
        baseusuarios.coleccion_usuarios = FakeColeccion(
            [dict(CUENTA_ADMIN), dict(CUENTA_OPERATIVO)])

    def tearDown(self):
        baseusuarios.coleccion_usuarios = self._respaldo
        otros_costos._actor_oc.set(None)

    def test_sin_token_rechazado(self):
        r = self.client.get("/otros-costos/mi-alcance", params={"usuario": "ADMIN.X"})
        self.assertEqual(r.status_code, 401)

    def test_usuario_parametro_ya_no_suplanta(self):
        """La prueba clave: token de OPERATIVO + usuario=ADMIN.X en el query →
        la identidad ES la del token (perfil OPERATIVO), no la del parámetro."""
        token = _crear_token_baseusuario(CUENTA_OPERATIVO)
        r = self.client.get(
            "/otros-costos/mi-alcance",
            params={"usuario": "ADMIN.X"},
            headers={"Authorization": f"Bearer {token}"},
        )
        self.assertEqual(r.status_code, 200, r.text)
        self.assertEqual(r.json()["perfil"], "OPERATIVO")


class GuardCuentasPlaca(unittest.TestCase):
    def setUp(self):
        self.client = _cliente(cuentas_placa.router)
        self._respaldo = baseusuarios.coleccion_usuarios
        baseusuarios.coleccion_usuarios = FakeColeccion([dict(CUENTA_ADMIN)])

    def tearDown(self):
        baseusuarios.coleccion_usuarios = self._respaldo
        otros_costos._actor_oc.set(None)

    def test_sin_token_rechazado(self):
        """Datos bancarios de conductores: el router entero exige Bearer."""
        r = self.client.get("/cuentas-placa/", params={"usuario": "ADMIN.X"})
        self.assertIn(r.status_code, (401, 422))  # 401 del guard; 422 si faltan params


class GuardIndicadoresCliente(unittest.TestCase):
    def setUp(self):
        self.client = _cliente(indicadores_cliente.router)
        self._respaldo = baseusuarios.coleccion_usuarios
        baseusuarios.coleccion_usuarios = FakeColeccion([dict(CUENTA_ADMIN)])

    def tearDown(self):
        baseusuarios.coleccion_usuarios = self._respaldo
        indicadores_cliente._actor_ic.set(None)

    def test_sin_token_rechazado(self):
        r = self.client.get("/indicadores-cliente/mis-indicadores",
                            params={"usuario": "ADMIN.X"})
        self.assertEqual(r.status_code, 401)


if __name__ == "__main__":
    unittest.main()
