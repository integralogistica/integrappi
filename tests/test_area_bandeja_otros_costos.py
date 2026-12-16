"""(2026-12-16) Filtro de bandeja por ÁREA del flujo en Otros Costos
(GET /otros-costos/?area=...): quién tiene la pelota HOY. Mismo criterio de
areas del tablero de indicadores, incluida la devolución dirigida al trámite
del Analista. El _match_documento del stub no soporta $or+$ne combinados,
por eso este archivo trae su propio matcher mínimo."""
import unittest
from datetime import datetime

from bson import ObjectId
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient

from rutas import otros_costos, baseusuarios
from rutas.baseusuarios import _crear_token_baseusuario
from rutas.otros_costos import _construir_filtro_listado, _filtro_area_oc
from tests.test_alta_seguridad import FakeColeccion, _CursorFake

CUENTA_ADMIN = {"_id": ObjectId(), "usuario": "ADMIN.X", "perfil": "ADMIN",
                "nombre": "Admin", "regional": "TODOS", "activo": True,
                "clientes_aprobacion": []}


# ── Matcher mínimo para las queries del listado ─────────────────────────────

def _valor(d, camino):
    cur = d
    for parte in camino.split("."):
        if not isinstance(cur, dict):
            return None
        cur = cur.get(parte)
    return cur


def _match(d, filtro):
    for campo, esperado in (filtro or {}).items():
        if campo == "$or":
            if not any(_match(d, cond) for cond in esperado):
                return False
            continue
        if campo == "$and":
            if not all(_match(d, cond) for cond in esperado):
                return False
            continue
        actual = _valor(d, campo)
        if isinstance(esperado, dict):
            # $ne también matchea docs VIEJOS sin el campo (comportamiento Mongo).
            if "$ne" in esperado and actual == esperado["$ne"]:
                return False
            if "$exists" in esperado and (campo in d) != esperado["$exists"]:
                return False
            if "$regex" in esperado:
                import re as _re
                opciones = _re.IGNORECASE if "i" in esperado.get("$options", "") else 0
                if not _re.search(esperado["$regex"], str(actual or ""), opciones):
                    return False
        elif actual != esperado:
            return False
    return True


class ColActivosFake:
    def __init__(self, documentos=None):
        self.documents = list(documentos or [])

    def count_documents(self, filtro=None):
        return len([d for d in self.documents if _match(d, filtro)])

    def find(self, filtro=None, *a, **k):
        return _CursorFake([d for d in self.documents if _match(d, filtro)])


H = datetime(2026, 12, 16, 15, 0, 0)

DOCS = [
    {"consecutivo": "B-1", "estado": "borrador", "created_at": H, "valor_total": 100},
    {"consecutivo": "D-1", "estado": "devuelto", "created_at": H, "valor_total": 200},
    # Devolución dirigida al TRÁMITE: la pelota la tiene el Analista.
    {"consecutivo": "D-2", "estado": "devuelto", "created_at": H, "valor_total": 300,
     "devolucion_info": {"etapa": "tramite"}},
    {"consecutivo": "P-1", "estado": "pendiente_aprobacion", "created_at": H, "valor_total": 400},
    {"consecutivo": "A-1", "estado": "aprobado", "tramite_vulcano": "pendiente",
     "created_at": H, "valor_total": 500},
    {"consecutivo": "A-2", "estado": "aprobado", "tramite_vulcano": "ok",
     "created_at": H, "valor_total": 600},
    # Terminal: no pertenece a ninguna área activa.
    {"consecutivo": "R-1", "estado": "rechazado", "created_at": H, "valor_total": 700},
]


class FiltroAreaOcTests(unittest.TestCase):
    """Pruebas puras del criterio de áreas (sin Mongo)."""

    def setUp(self):
        self.info = {"usuario": "ADMIN.X", "perfil": "ADMIN", "regional": "TODOS",
                     "clientes_aprobacion": []}

    def test_area_operativo_borrador_y_devuelta_al_creador(self):
        f = _filtro_area_oc("operativo")
        self.assertIn("$or", f)
        # ADMIN sin scope: el filtro queda plano en el listado.
        filtro = _construir_filtro_listado(self.info, None, None, None, None, None, None, None,
                                           area="operativo")
        self.assertIn("$or", filtro)

    def test_area_pago_exige_tramite_ok(self):
        self.assertEqual(_filtro_area_oc("pago"),
                         {"estado": "aprobado", "tramite_vulcano": "ok"})

    def test_area_invalida_rechazada(self):
        with self.assertRaises(ValueError):
            _filtro_area_oc("gerencia")
        with self.assertRaises(HTTPException) as ctx:
            _construir_filtro_listado(self.info, None, None, None, None, None, None, None,
                                      area="cualquiera")
        self.assertEqual(ctx.exception.status_code, 400)


class ListadoPorAreaTests(unittest.TestCase):
    """End-to-end: GET /otros-costos/ con ?area= devuelve solo lo de esa área."""

    def setUp(self):
        app = FastAPI()
        app.include_router(otros_costos.router)
        self.client = TestClient(app, raise_server_exceptions=False)
        self._respaldo_usuarios = baseusuarios.coleccion_usuarios
        baseusuarios.coleccion_usuarios = FakeColeccion([dict(CUENTA_ADMIN)])
        self._respaldo_activos = otros_costos.col_activos
        otros_costos.col_activos = ColActivosFake([dict(d) for d in DOCS])
        self.token = _crear_token_baseusuario(CUENTA_ADMIN)

    def tearDown(self):
        baseusuarios.coleccion_usuarios = self._respaldo_usuarios
        otros_costos.col_activos = self._respaldo_activos
        otros_costos._actor_oc.set(None)

    def _listar(self, **params):
        r = self.client.get(
            "/otros-costos/",
            params={"usuario": "ADMIN.X", **params},
            headers={"Authorization": f"Bearer {self.token}"},
        )
        return r

    @staticmethod
    def _consecutivos(r):
        return sorted(it["consecutivo"] for it in r.json()["items"])

    def test_sin_area_trae_todo(self):
        r = self._listar()
        self.assertEqual(r.status_code, 200, r.text)
        self.assertEqual(self._consecutivos(r), ["A-1", "A-2", "B-1", "D-1", "D-2", "P-1", "R-1"])

    def test_area_operativo(self):
        r = self._listar(area="operativo")
        self.assertEqual(self._consecutivos(r), ["B-1", "D-1"])

    def test_area_aprobacion(self):
        r = self._listar(area="aprobacion")
        self.assertEqual(self._consecutivos(r), ["P-1"])

    def test_area_tramite_incluye_devuelta_al_tramite(self):
        r = self._listar(area="tramite")
        self.assertEqual(self._consecutivos(r), ["A-1", "D-2"])

    def test_area_pago_solo_tramite_ok(self):
        r = self._listar(area="pago")
        self.assertEqual(self._consecutivos(r), ["A-2"])

    def test_area_invalida_400(self):
        self.assertEqual(self._listar(area="nueva").status_code, 400)


if __name__ == "__main__":
    unittest.main()
