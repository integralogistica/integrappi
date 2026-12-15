"""Tests del módulo FMC Planeación (2026-12-15): funciones puras de fechas del
mes siguiente (domingo/festivo se corren, SÁBADO NO — decisión del usuario),
recortes de fin de mes, cruce de año y permisos del router (CLIENTE_FMC 403).
Las queries SQL se cubren con e2e manual (no hay fixture PostgreSQL local —
misma decisión que tests/test_fmc_pacientes.py)."""
import sys
import types
import unittest
from datetime import date
from unittest.mock import MagicMock

if "bd.bd_cliente" not in sys.modules:
    _stub = types.ModuleType("bd.bd_cliente")

    class _BDFake(dict):
        def __getitem__(self, clave):
            return self.setdefault(clave, MagicMock())

    _stub.bd_cliente = _BDFake()
    sys.modules["bd.bd_cliente"] = _stub

from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient

from bson import ObjectId

from rutas import otros_costos, baseusuarios, fmc_planeacion
from rutas.baseusuarios import _crear_token_baseusuario
from tests.test_alta_seguridad import FakeColeccion


def cliente_de_prueba(router) -> TestClient:
    app = FastAPI()
    app.include_router(router)
    return TestClient(app, raise_server_exceptions=False)


# Festivos reales de los años que usan los tests (misma fuente del backend).
FESTIVOS = fmc_planeacion._festivos_rango(2026, 2028)


class TestFechaSiguienteMes(unittest.TestCase):
    """Regla base: mismo día del mes; domingo/festivo → siguiente despachable
    (SÁBADO SÍ se despacha); día recortado al último día del mes destino."""

    def test_dia_normal_sin_ajuste(self):
        f, motivo = fmc_planeacion._fecha_siguiente_mes(date(2027, 1, 5), FESTIVOS)
        self.assertEqual(f, date(2027, 2, 5))
        self.assertIsNone(motivo)

    def test_sabado_NO_se_corre(self):
        # 2027-02-06 es sábado: queda sábado (decisión del usuario 2026-12-15).
        f, motivo = fmc_planeacion._fecha_siguiente_mes(date(2027, 1, 6), FESTIVOS)
        self.assertEqual(f, date(2027, 2, 6))
        self.assertIsNone(motivo)

    def test_domingo_corre_a_lunes(self):
        # 2027-02-07 es domingo → corre al lunes 2027-02-08.
        f, motivo = fmc_planeacion._fecha_siguiente_mes(date(2027, 1, 7), FESTIVOS)
        self.assertEqual(f, date(2027, 2, 8))
        self.assertIn("domingo", motivo)

    def test_festivo_corre_al_siguiente(self):
        # 2027-01-01 (Año Nuevo, viernes festivo): base 2026-12-01 cruza el año.
        f, motivo = fmc_planeacion._fecha_siguiente_mes(date(2026, 12, 1), FESTIVOS)
        self.assertEqual(f, date(2027, 1, 2))   # sábado: despachable
        self.assertIn("festivo", motivo)

    def test_viernes_santo_corre(self):
        # Viernes Santo 2027 = 2027-03-26 (Pascua 28-mar): base 2027-02-26.
        f, motivo = fmc_planeacion._fecha_siguiente_mes(date(2027, 2, 26), FESTIVOS)
        self.assertEqual(f, date(2027, 3, 27))  # sábado: despachable
        self.assertIn("festivo", motivo)

    def test_recorte_fin_de_mes(self):
        # 31/mar → 30/abr (abril no tiene 31); 2027-04-30 es viernes.
        f, motivo = fmc_planeacion._fecha_siguiente_mes(date(2027, 3, 31), FESTIVOS)
        self.assertEqual(f, date(2027, 4, 30))
        self.assertIn("recorte", motivo)

    def test_recorte_que_cae_domingo_avanza_de_mes(self):
        # 31/ene → 28/feb (recorte) y 2027-02-28 es DOMINGO → 01/mar (lunes).
        f, motivo = fmc_planeacion._fecha_siguiente_mes(date(2027, 1, 31), FESTIVOS)
        self.assertEqual(f, date(2027, 3, 1))
        self.assertIn("recorte", motivo)
        self.assertIn("domingo", motivo)

    def test_diciembre_cruza_anio(self):
        # 15/dic/2026 → 15/ene/2027 (viernes, no festivo).
        f, motivo = fmc_planeacion._fecha_siguiente_mes(date(2026, 12, 15), FESTIVOS)
        self.assertEqual(f, date(2027, 1, 15))
        self.assertIsNone(motivo)

    def test_es_despachable(self):
        self.assertTrue(fmc_planeacion._es_despachable(date(2027, 2, 6), FESTIVOS))    # sábado
        self.assertFalse(fmc_planeacion._es_despachable(date(2027, 2, 7), FESTIVOS))   # domingo
        self.assertFalse(fmc_planeacion._es_despachable(date(2027, 1, 1), FESTIVOS))   # festivo
        self.assertTrue(fmc_planeacion._es_despachable(date(2027, 1, 4), FESTIVOS))    # lunes


class TestParsearMes(unittest.TestCase):
    def test_mes_valido(self):
        self.assertEqual(fmc_planeacion._parsear_mes("2027-01"), (date(2027, 1, 1), 2027, 1))

    def test_malformados_422(self):
        for mal in ("ene-2027", "2027/01", "2027-13", "2027-1", ""):
            with self.assertRaises(HTTPException) as ctx:
                fmc_planeacion._parsear_mes(mal)
            self.assertEqual(ctx.exception.status_code, 422)


class CursorCola:
    """Cursor mínimo con COLA de resultados: cada fetchone/fetchall consume el
    siguiente resultado inyectado (los endpoints hacen varias queries)."""
    def __init__(self, fetchall=None, fetchone=None):
        self._fetchall = list(fetchall or [])
        self._fetchone = list(fetchone or [])
        self.sqls = []

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql, params=None):
        self.sqls.append(sql)

    def fetchone(self):
        return self._fetchone.pop(0) if self._fetchone else {"n": 0}

    def fetchall(self):
        return self._fetchall.pop(0) if self._fetchall else []


class ConexionCola:
    def __init__(self, cursor):
        self._cur = cursor

    def cursor(self, cursor_factory=None):
        return self._cur


def _conexion_con(cursor):
    class _cm:
        def __enter__(self):
            return ConexionCola(cursor)

        def __exit__(self, *a):
            return False

    return _cm()


CUENTA_ADMIN = {"_id": ObjectId(), "usuario": "ADMIN.X", "perfil": "ADMIN",
                "nombre": "Admin", "regional": "TODOS", "activo": True}
CUENTA_FMC = {"_id": ObjectId(), "usuario": "FMC.Y", "perfil": "CLIENTE_FMC",
              "nombre": "Cliente FMC", "regional": "", "activo": True}


class TestRouterPlaneacion(unittest.TestCase):
    """JWT real (patrón TestPermisosRouter de test_fmc_pacientes) + PG fakeado
    con colas de resultados por query."""
    def setUp(self):
        self._respaldo = baseusuarios.coleccion_usuarios
        baseusuarios.coleccion_usuarios = FakeColeccion(
            [dict(CUENTA_ADMIN), dict(CUENTA_FMC)])
        self._conn_backup = fmc_planeacion._conexion
        self._schema_backup = fmc_planeacion._asegurar_schema_fmc
        fmc_planeacion._asegurar_schema_fmc = lambda: None
        self.client = cliente_de_prueba(fmc_planeacion.router)

    def tearDown(self):
        baseusuarios.coleccion_usuarios = self._respaldo
        otros_costos._actor_oc.set(None)
        fmc_planeacion._conexion = self._conn_backup
        fmc_planeacion._asegurar_schema_fmc = self._schema_backup

    def _headers(self, cuenta):
        return {"Authorization": f"Bearer {_crear_token_baseusuario(cuenta)}"}

    def _fakear(self, cursor):
        fmc_planeacion._conexion = lambda: _conexion_con(cursor)

    # ── Permisos ──────────────────────────────────────────────────────────────
    def test_tablero_sin_token_401(self):
        r = self.client.get("/fmc/planeacion/tablero")
        self.assertEqual(r.status_code, 401)

    def test_cliente_fmc_403_en_todo(self):
        h = self._headers(CUENTA_FMC)
        self.assertEqual(self.client.get("/fmc/planeacion/tablero", headers=h).status_code, 403)
        self.assertEqual(self.client.get("/fmc/planeacion/topes", headers=h).status_code, 403)
        self.assertEqual(
            self.client.put("/fmc/planeacion/topes", json={"cedi": "BOGOTA", "tope": 10}, headers=h).status_code, 403)
        self.assertEqual(
            self.client.post("/fmc/planeacion/mover", json={"id": 1, "fecha_nueva": "2027-01-05"}, headers=h).status_code, 403)
        self.assertEqual(
            self.client.post("/fmc/planeacion/generar-mes", json={"mes_base": "2027-01"}, headers=h).status_code, 403)

    # ── Tablero ───────────────────────────────────────────────────────────────
    def test_tablero_forma_y_agrupacion(self):
        cur = CursorCola(
            fetchall=[
                [   # query de programación del mes (ya con el COALESCE del SQL)
                    {"id": 1, "cedula": "12345678", "nombre": "María Pérez",
                     "fecha_entrega": date(2027, 1, 4), "estado": "PROGRAMADA", "nota": "",
                     "ruta": "R1 NORTE", "cedi": "BOGOTA"},
                    {"id": 2, "cedula": "87654321", "nombre": "José",
                     "fecha_entrega": date(2027, 1, 4), "estado": "PROGRAMADA", "nota": "",
                     "ruta": None, "cedi": "SIN CEDI"},
                ],
                [   # topes
                    {"cedi": "BOGOTA", "tope": 40},
                ],
            ],
        )
        self._fakear(cur)
        r = self.client.get("/fmc/planeacion/tablero",
                            params={"mes": "2027-01"}, headers=self._headers(CUENTA_ADMIN))
        self.assertEqual(r.status_code, 200)
        d = r.json()
        self.assertEqual(d["mes"], "2027-01")
        self.assertEqual(d["total_mes"], 2)
        self.assertEqual(d["topes"], {"BOGOTA": 40})
        self.assertIn("2027-01-01", d["festivos"])            # Año Nuevo
        self.assertEqual(len(d["dias"]), 31)                   # enero completo
        d4 = next(x for x in d["dias"] if x["fecha"] == "2027-01-04")
        self.assertEqual(d4["total"], 2)
        self.assertEqual(d4["por_cedi"], {"BOGOTA": 1, "SIN CEDI": 1})
        self.assertEqual({p["cedi"] for p in d4["pacientes"]}, {"BOGOTA", "SIN CEDI"})
        d3 = next(x for x in d["dias"] if x["fecha"] == "2027-01-03")
        self.assertTrue(d3["domingo"])                          # 3/ene/2027 domingo
        self.assertEqual(d3["total"], 0)

    def test_tablero_mes_malformado_422(self):
        self._fakear(CursorCola())
        r = self.client.get("/fmc/planeacion/tablero",
                            params={"mes": "ene-2027"}, headers=self._headers(CUENTA_ADMIN))
        self.assertEqual(r.status_code, 422)

    # ── Mover ─────────────────────────────────────────────────────────────────
    def test_mover_colision_409(self):
        cur = CursorCola(fetchone=[
            {"id": 1, "cedula": "12345678", "fecha_entrega": date(2027, 1, 4),
             "estado": "PROGRAMADA", "nota": ""},
            {"1": 1},   # la query de colisión encuentra otra entrega ese día
        ])
        self._fakear(cur)
        r = self.client.post("/fmc/planeacion/mover",
                             json={"id": 1, "fecha_nueva": "2027-01-06"},
                             headers=self._headers(CUENTA_ADMIN))
        self.assertEqual(r.status_code, 409)

    def test_mover_misma_fecha_sin_cambios(self):
        cur = CursorCola(fetchone=[
            {"id": 1, "cedula": "12345678", "fecha_entrega": date(2027, 1, 4),
             "estado": "PROGRAMADA", "nota": ""},
        ])
        self._fakear(cur)
        r = self.client.post("/fmc/planeacion/mover",
                             json={"id": 1, "fecha_nueva": "2027-01-04"},
                             headers=self._headers(CUENTA_ADMIN))
        self.assertEqual(r.status_code, 200)
        self.assertIn("Sin cambios", r.json()["mensaje"])

    def test_mover_inexistente_404(self):
        self._fakear(CursorCola(fetchone=[None]))
        r = self.client.post("/fmc/planeacion/mover",
                             json={"id": 99, "fecha_nueva": "2027-01-06"},
                             headers=self._headers(CUENTA_ADMIN))
        self.assertEqual(r.status_code, 404)

    # ── Topes ─────────────────────────────────────────────────────────────────
    def test_tope_negativo_422(self):
        self._fakear(CursorCola())
        r = self.client.put("/fmc/planeacion/topes",
                            json={"cedi": "BOGOTA", "tope": -1},
                            headers=self._headers(CUENTA_ADMIN))
        self.assertEqual(r.status_code, 422)

    def test_generar_mes_dry_run_no_toca_bd(self):
        # Dry-run: query del mes base y query de existentes, NADA de INSERT.
        cur = CursorCola(fetchall=[
            [{"cedula": "12345678", "fecha_entrega": date(2027, 1, 7), "activo": True}],
            [],   # existentes en el rango destino
        ])
        self._fakear(cur)
        r = self.client.post("/fmc/planeacion/generar-mes",
                             json={"mes_base": "2027-01", "aplicar": False},
                             headers=self._headers(CUENTA_ADMIN))
        self.assertEqual(r.status_code, 200)
        d = r.json()
        self.assertFalse(d["aplicado"])
        self.assertEqual(d["mes_nuevo"], "2027-02")
        self.assertEqual(d["resumen"]["a_crear"], 1)
        # 7/ene → 7/feb/2027 que es domingo → corre al lunes 8.
        self.assertEqual(d["a_crear"][0]["fecha_nueva"], "2027-02-08")
        self.assertFalse(any("INSERT INTO" in s for s in cur.sqls))


if __name__ == "__main__":
    unittest.main()
