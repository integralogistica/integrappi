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
    """Regla base: mismo día del mes (o del ANCLA, que viaja inmune a los
    recortes); domingo/festivo → siguiente despachable (SÁBADO SÍ se despacha)
    PERO SIN CRUZAR de mes — si cruzaría, retrocede al último día hábil del
    mes (2026-12-16, decisión del usuario); día recortado al último día del
    mes destino."""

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
        # 2027-02-07 es domingo → corre al lunes 2027-02-08 (el corrido hacia
        # adelante sigue siendo la regla mientras no cruce de mes).
        f, motivo = fmc_planeacion._fecha_siguiente_mes(date(2027, 1, 7), FESTIVOS)
        self.assertEqual(f, date(2027, 2, 8))
        self.assertIn("domingo", motivo)
        self.assertNotIn("último día hábil", motivo)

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

    def test_recorte_que_cae_domingo_NO_cruza_de_mes(self):
        # (2026-12-16) 31/ene → 28/feb (recorte) y 2027-02-28 es DOMINGO: como
        # el corrido saldría del mes, RETROCEDE al último hábil → 27/feb
        # (sábado, despachable). Nunca 01/mar.
        f, motivo = fmc_planeacion._fecha_siguiente_mes(date(2027, 1, 31), FESTIVOS)
        self.assertEqual(f, date(2027, 2, 27))
        self.assertIn("recorte", motivo)
        self.assertIn("domingo", motivo)
        self.assertIn("último día hábil", motivo)

    def test_diciembre_cruza_anio(self):
        # 15/dic/2026 → 15/ene/2027 (viernes, no festivo).
        f, motivo = fmc_planeacion._fecha_siguiente_mes(date(2026, 12, 15), FESTIVOS)
        self.assertEqual(f, date(2027, 1, 15))
        self.assertIsNone(motivo)

    # ── Ancla preservada (2026-12-16): el día "ideal" viaja con la generación
    #    y es inmune a los recortes de fin de mes. ────────────────────────────
    def test_ancla_recuperada_el_mes_siguiente(self):
        # Vivió 30/jun (recortado) pero su ancla ES 31: en julio vuelve al 31
        # (2027-07-31, sábado despachable), sin motivo de recorte.
        f, motivo = fmc_planeacion._fecha_siguiente_mes(date(2027, 6, 30), FESTIVOS, dia_ancla=31)
        self.assertEqual(f, date(2027, 7, 31))
        self.assertIsNone(motivo)

    def test_ancla_recuperada_en_festivo_retrocede(self):
        # Ancla 31 → 31/may/2027 es el LUNES de traslado del Corpus Christi
        # (festivo Ley Emiliani): el corrido cruzaría a junio → retrocede al
        # último hábil del mes, 29/may (sábado; 30 es domingo).
        f, motivo = fmc_planeacion._fecha_siguiente_mes(date(2027, 4, 30), FESTIVOS, dia_ancla=31)
        self.assertEqual(f, date(2027, 5, 29))
        self.assertIn("festivo", motivo)
        self.assertIn("último día hábil", motivo)

    def test_ancla_desde_febrero_recortado(self):
        # 28/feb con ancla 31 → marzo sí tiene 31 → 31/mar (miércoles).
        f, motivo = fmc_planeacion._fecha_siguiente_mes(date(2027, 2, 28), FESTIVOS, dia_ancla=31)
        self.assertEqual(f, date(2027, 3, 31))
        self.assertIsNone(motivo)

    def test_ancla_tambien_se_recorta_y_no_cruza(self):
        # Ancla 31 → feb recorta a 28 (domingo 2027) → retrocede a 27/feb.
        f, motivo = fmc_planeacion._fecha_siguiente_mes(date(2027, 1, 30), FESTIVOS, dia_ancla=31)
        self.assertEqual(f, date(2027, 2, 27))
        self.assertIn("recorte", motivo)
        self.assertIn("último día hábil", motivo)

    def test_sin_ancla_usa_el_dia_de_la_fecha(self):
        # dia_ancla=None (filas de semilla): mismo comportamiento de siempre.
        f, motivo = fmc_planeacion._fecha_siguiente_mes(date(2027, 3, 31), FESTIVOS, dia_ancla=None)
        self.assertEqual(f, date(2027, 4, 30))
        self.assertIn("recorte", motivo)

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
CUENTA_OPERATIVO = {"_id": ObjectId(), "usuario": "OPR.Z", "perfil": "OPERATIVO",
                    "nombre": "Operativo", "regional": "FUNZA", "activo": True}
CUENTA_COORDINADOR = {"_id": ObjectId(), "usuario": "COO.W", "perfil": "COORDINADOR",
                      "nombre": "Coordinador", "regional": "FUNZA", "activo": True}


class TestRouterPlaneacion(unittest.TestCase):
    """JWT real (patrón TestPermisosRouter de test_fmc_pacientes) + PG fakeado
    con colas de resultados por query."""
    def setUp(self):
        self._respaldo = baseusuarios.coleccion_usuarios
        baseusuarios.coleccion_usuarios = FakeColeccion(
            [dict(CUENTA_ADMIN), dict(CUENTA_FMC), dict(CUENTA_OPERATIVO), dict(CUENTA_COORDINADOR)])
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

    def test_cliente_fmc_ve_pero_no_edita(self):
        # (2026-12-16) CLIENTE_FMC entra al tablero como VISUALIZADOR: ve el
        # tablero y los topes, pero TODA escritura le da 403.
        h = self._headers(CUENTA_FMC)
        self._fakear(CursorCola(fetchall=[[], []]))
        self.assertEqual(self.client.get("/fmc/planeacion/tablero", params={"mes": "2027-01"}, headers=h).status_code, 200)
        self._fakear(CursorCola(fetchall=[[]]))
        self.assertEqual(self.client.get("/fmc/planeacion/topes", params={"mes": "2027-01"}, headers=h).status_code, 200)
        self.assertEqual(
            self.client.put("/fmc/planeacion/topes", json={"cedi": "BOGOTA", "tope": 10}, headers=h).status_code, 403)
        self.assertEqual(
            self.client.post("/fmc/planeacion/mover", json={"id": 1, "fecha_nueva": "2027-01-05"}, headers=h).status_code, 403)
        self.assertEqual(
            self.client.post("/fmc/planeacion/generar-mes", json={"mes_base": "2027-01"}, headers=h).status_code, 403)

    # ── Niveles (2026-12-16): OPERATIVO/CONTROL = visualizador; COORDINADOR
    #    igual que ANALISTA; ADMIN todo. ──────────────────────────────────────
    def test_operativo_ve_pero_no_edita(self):
        h = self._headers(CUENTA_OPERATIVO)
        # Ve el tablero (y de ahí exporta el Excel en el cliente).
        self._fakear(CursorCola(fetchall=[[], []]))
        self.assertEqual(self.client.get("/fmc/planeacion/tablero", params={"mes": "2027-01"}, headers=h).status_code, 200)
        # Nada de escribir/generar.
        self._fakear(CursorCola())
        self.assertEqual(
            self.client.put("/fmc/planeacion/topes", json={"cedi": "FUNZA", "tope": 10}, headers=h).status_code, 403)
        self.assertEqual(
            self.client.post("/fmc/planeacion/mover", json={"id": 1, "fecha_nueva": "2027-01-05"}, headers=h).status_code, 403)
        self.assertEqual(
            self.client.post("/fmc/planeacion/mover-varios",
                             json={"fecha_origen": "2027-01-04", "fecha_destino": "2027-01-06", "cantidad": 2},
                             headers=h).status_code, 403)
        self.assertEqual(
            self.client.post("/fmc/planeacion/generar-mes", json={"mes_base": "2027-01"}, headers=h).status_code, 403)
        self.assertEqual(
            self.client.get("/fmc/planeacion/ultima-semilla", headers=h).status_code, 403)

    def test_coordinador_igual_que_analista(self):
        # Coordinador ve el tablero y puede subir la semilla (el POST mismo
        # falla por el contenido, PERO pasa el permiso: 422 ≠ 403).
        h = self._headers(CUENTA_COORDINADOR)
        self._fakear(CursorCola(fetchall=[[], []]))
        self.assertEqual(self.client.get("/fmc/planeacion/tablero", params={"mes": "2027-01"}, headers=h).status_code, 200)
        self._fakear(CursorCola())
        self.assertEqual(
            self.client.post(
                "/fmc/planeacion/importar-semilla",
                files={"archivo": ("s.csv", b"x", "text/csv")},
                headers=h).status_code, 422)   # pasó el 403 de permisos
        self._fakear(CursorCola(fetchone=[None]))
        self.assertEqual(
            self.client.get("/fmc/planeacion/ultima-semilla", headers=h).status_code, 200)

    # ── Tablero ───────────────────────────────────────────────────────────────
    def test_tablero_forma_y_agrupacion(self):
        cur = CursorCola(
            fetchall=[
                [   # query de programación del mes (ya con el COALESCE del SQL)
                    {"id": 1, "cedula": "12345678", "nombre": "María Pérez",
                     "fecha_entrega": date(2027, 1, 4), "estado": "PROGRAMADA", "nota": "",
                     "ruta": "R1 NORTE", "cedi": "BOGOTA", "municipio": "BOGOTA"},
                    {"id": 2, "cedula": "87654321", "nombre": "José",
                     "fecha_entrega": date(2027, 1, 4), "estado": "PROGRAMADA", "nota": "",
                     "ruta": None, "cedi": "SIN CEDI", "municipio": None},
                ],
                [   # topes (2026-12-16: con mes; GEN = general heredable)
                    {"cedi": "BOGOTA", "mes": "GEN", "tope": 40},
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
        self.assertEqual(d["topes"], {"BOGOTA": 40, "SIN CEDI": 0})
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

    def test_tablero_filtro_por_rutas(self):
        # (2026-12-16) El dropdown se llena con las rutas del ALCANCE (ambas),
        # pero el filtro deja ver solo la pedida.
        cur = CursorCola(
            fetchall=[
                [
                    {"id": 1, "cedula": "111", "nombre": "Ana", "fecha_entrega": date(2027, 1, 4),
                     "estado": "PROGRAMADA", "nota": "", "ruta": "R1 NORTE", "cedi": "FUNZA", "municipio": "MOSQUERA"},
                    {"id": 2, "cedula": "222", "nombre": "Beto", "fecha_entrega": date(2027, 1, 4),
                     "estado": "PROGRAMADA", "nota": "", "ruta": "R2 SUR", "cedi": "FUNZA", "municipio": "FACA"},
                    {"id": 3, "cedula": "333", "nombre": "Caro", "fecha_entrega": date(2027, 1, 5),
                     "estado": "PROGRAMADA", "nota": "", "ruta": "R1 NORTE", "cedi": "FUNZA", "municipio": "MOSQUERA"},
                ],
                [{"cedi": "FUNZA", "mes": "GEN", "tope": 40}],
            ],
        )
        self._fakear(cur)
        r = self.client.get("/fmc/planeacion/tablero",
                            params={"mes": "2027-01", "ruta": "R1 NORTE"},
                            headers=self._headers(CUENTA_ADMIN))
        self.assertEqual(r.status_code, 200)
        d = r.json()
        self.assertEqual(d["rutas"], ["R1 NORTE", "R2 SUR"])   # alcance completo
        self.assertEqual(d["total_mes"], 2)                    # solo R1
        d5 = next(x for x in d["dias"] if x["fecha"] == "2027-01-05")
        self.assertEqual(d5["total"], 1)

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

    def test_mover_mas_de_3_dias_422(self):
        # La entrega está el 2027-01-05; moverla al 09 (4 días) queda prohibido.
        cur = CursorCola(fetchone=[
            {"id": 1, "cedula": "12345678", "fecha_entrega": date(2027, 1, 5),
             "estado": "PROGRAMADA", "nota": ""},
        ])
        self._fakear(cur)
        r = self.client.post("/fmc/planeacion/mover",
                             json={"id": 1, "fecha_nueva": "2027-01-09"},
                             headers=self._headers(CUENTA_ADMIN))
        self.assertEqual(r.status_code, 422)
        self.assertIn("3 días", r.json()["detail"])

    # ── Topes (por mes desde 2026-12-16: GEN = general heredable) ─────────────
    def test_tope_negativo_422(self):
        self._fakear(CursorCola())
        r = self.client.put("/fmc/planeacion/topes",
                            json={"cedi": "BOGOTA", "tope": -1},
                            headers=self._headers(CUENTA_ADMIN))
        self.assertEqual(r.status_code, 422)

    def test_tope_mes_malformado_422(self):
        self._fakear(CursorCola())
        r = self.client.put("/fmc/planeacion/topes",
                            json={"cedi": "FUNZA", "tope": 10, "mes": "ene-27"},
                            headers=self._headers(CUENTA_ADMIN))
        self.assertEqual(r.status_code, 422)
        r = self.client.get("/fmc/planeacion/topes", params={"mes": "2027-13"},
                            headers=self._headers(CUENTA_ADMIN))
        self.assertEqual(r.status_code, 422)

    def test_tablero_tope_propio_del_mes_pisa_al_general(self):
        # FUNZA llega como NOMBRE y el tope propio está por CÓDIGO (CO07): la
        # clave canónica los une. El tope de OTRO mes no cuenta.
        cur = CursorCola(fetchall=[
            [
                {"id": 1, "cedula": "111", "nombre": "Ana", "fecha_entrega": date(2027, 1, 4),
                 "estado": "PROGRAMADA", "nota": "", "ruta": "R1", "cedi": "FUNZA", "municipio": "MOSQUERA"},
            ],
            [   # general 200 · propio de enero 150 · otro mes (ignora)
                {"cedi": "FUNZA", "mes": "GEN", "tope": 200},
                {"cedi": "CO07", "mes": "2027-01", "tope": 150},
                {"cedi": "CO05", "mes": "2026-12", "tope": 999},
            ],
        ])
        self._fakear(cur)
        r = self.client.get("/fmc/planeacion/tablero",
                            params={"mes": "2027-01"}, headers=self._headers(CUENTA_ADMIN))
        self.assertEqual(r.status_code, 200)
        d = r.json()
        self.assertEqual(d["topes"].get("FUNZA"), 150)   # clave cruda del catálogo
        self.assertEqual(d["topes"].get("CO07"), 150)    # clave canónica

    def test_topes_listar_efectivos_del_mes(self):
        cur = CursorCola(fetchall=[
            [
                {"cedi": "CO04", "mes": "GEN", "tope": 120,
                 "actualizado_por": "SEED", "actualizado_en": "2026-12-16T10:00:00"},
                {"cedi": "CO07", "mes": "2027-01", "tope": 150,
                 "actualizado_por": "ADMIN.X", "actualizado_en": "2026-12-16T11:00:00"},
                {"cedi": "FUNZA", "mes": "GEN", "tope": 200,
                 "actualizado_por": "SEED", "actualizado_en": "2026-12-16T10:00:00"},
            ],
        ])
        self._fakear(cur)
        r = self.client.get("/fmc/planeacion/topes", params={"mes": "2027-01"},
                            headers=self._headers(CUENTA_ADMIN))
        self.assertEqual(r.status_code, 200)
        items = {i["cedi"]: i for i in r.json()["items"]}
        # BAQ: hereda el general 120.
        self.assertEqual(items["CO04"]["tope"], 120)
        self.assertEqual(items["CO04"]["fuente"], "general")
        self.assertEqual(items["CO04"]["tope_general"], 120)
        # FUNZA: clave canónica CO07 — el propio de enero (150) pisa al general
        # (200) y queda registrado de dónde vino.
        self.assertEqual(items["CO07"]["tope"], 150)
        self.assertEqual(items["CO07"]["fuente"], "mes")
        self.assertEqual(items["CO07"]["tope_general"], 200)

    def test_tope_guardar_por_mes_normaliza_cedi(self):
        # Guarda el tope de UN mes concreto; 'FUNZA' se normaliza a 'CO07' y el
        # upsert pasa a ser por (cedi, mes).
        cur = CursorCola(fetchone=[
            None,   # sin tope anterior
            {"cedi": "CO07", "mes": "2027-02", "tope": 180,
             "actualizado_por": "ADMIN.X", "actualizado_en": "2026-12-16T12:00:00"},
        ])
        self._fakear(cur)
        r = self.client.put("/fmc/planeacion/topes",
                            json={"cedi": "FUNZA", "tope": 180, "mes": "2027-02"},
                            headers=self._headers(CUENTA_ADMIN))
        self.assertEqual(r.status_code, 200)
        self.assertIn("2027-02", r.json()["mensaje"])
        self.assertTrue(any("ON CONFLICT (cedi, mes)" in s for s in cur.sqls))

    # ── Mover en lote (2026-12-16) ────────────────────────────────────────────
    def test_mover_varios_cliente_fmc_403(self):
        self._fakear(CursorCola())
        r = self.client.post(
            "/fmc/planeacion/mover-varios",
            json={"fecha_origen": "2027-01-04", "fecha_destino": "2027-01-06",
                  "ruta": "R1", "cantidad": 5},
            headers=self._headers(CUENTA_FMC))
        self.assertEqual(r.status_code, 403)

    def test_mover_varios_validaciones_422(self):
        self._fakear(CursorCola())
        h = self._headers(CUENTA_ADMIN)
        r = self.client.post("/fmc/planeacion/mover-varios",
                             json={"fecha_origen": "2027-01-04", "fecha_destino": "2027-01-04", "cantidad": 3},
                             headers=h)
        self.assertEqual(r.status_code, 422)   # misma fecha
        r = self.client.post("/fmc/planeacion/mover-varios",
                             json={"fecha_origen": "2027-01-04", "fecha_destino": "2027-01-06", "cantidad": 0},
                             headers=h)
        self.assertEqual(r.status_code, 422)   # cantidad < 1

    # ── Alcance máximo 3 días DESPACHABLES (2026-12-17; domingos y festivos
    #    del rango NO cuentan — ene-2027: 1=festivo vie, 3=dom) ────────────────
    def test_mover_varios_mas_de_3_dias_422(self):
        self._fakear(CursorCola())
        h = self._headers(CUENTA_ADMIN)
        # 5 → 9 de enero: 6,7,8,9 todos despachables = 4 días → prohibido.
        r = self.client.post("/fmc/planeacion/mover-varios",
                             json={"fecha_origen": "2027-01-05", "fecha_destino": "2027-01-09",
                                   "ruta": "R1", "cantidad": 2},
                             headers=h)
        self.assertEqual(r.status_code, 422)
        self.assertIn("sin contar domingos ni festivos", r.json()["detail"])
        # Hacia atrás también (9 → 4 de enero: 5 despachables).
        r = self.client.post("/fmc/planeacion/mover-varios",
                             json={"fecha_origen": "2027-01-09", "fecha_destino": "2027-01-04",
                                   "ruta": "R1", "cantidad": 2},
                             headers=h)
        self.assertEqual(r.status_code, 422)
        # 3 despachables exactos (5 → 8) SÍ se permite: llega a ejecutar la consulta.
        cur = CursorCola(fetchall=[[], [], [], []])
        self._fakear(cur)
        r = self.client.post("/fmc/planeacion/mover-varios",
                             json={"fecha_origen": "2027-01-05", "fecha_destino": "2027-01-08",
                                   "ruta": "R1", "cantidad": 2},
                             headers=h)
        self.assertEqual(r.status_code, 200)

    def test_mover_varios_domingo_no_cuenta(self):
        # 7 → 11 de enero: en el camino está el DOMINGO 10 — no cuenta, así que
        # son 3 despachables (8, 9 y 11) → PERMITIDO.
        cur = CursorCola(fetchall=[[], [], [], []])
        self._fakear(cur)
        r = self.client.post("/fmc/planeacion/mover-varios",
                             json={"fecha_origen": "2027-01-07", "fecha_destino": "2027-01-11",
                                   "ruta": "R1", "cantidad": 2},
                             headers=self._headers(CUENTA_ADMIN))
        self.assertEqual(r.status_code, 200)
        # Y el festivo del 1-ene tampoco: 4 → 1 son 2 despachables (3 es domingo).
        r = self.client.post("/fmc/planeacion/mover-varios",
                             json={"fecha_origen": "2027-01-04", "fecha_destino": "2027-01-01",
                                   "ruta": "R1", "cantidad": 2},
                             headers=self._headers(CUENTA_ADMIN))
        self.assertEqual(r.status_code, 200)

    def test_mover_varios_lote_y_colision(self):
        cur = CursorCola(fetchall=[
            [   # candidatos del día origen (orden alfabético simulado)
                {"id": 1, "cedula": "111", "nombre": "Ana", "estado": "PROGRAMADA", "nota": "", "ruta": "R1", "cedi": "FUNZA"},
                {"id": 2, "cedula": "222", "nombre": "Beto", "estado": "PROGRAMADA", "nota": "", "ruta": "R1", "cedi": "FUNZA"},
                {"id": 3, "cedula": "333", "nombre": "Caro", "estado": "PROGRAMADA", "nota": "", "ruta": "R1", "cedi": "FUNZA"},
            ],
            [{"cedula": "222"}],   # Beto ya tiene entrega el día destino → colisión
            [],                    # conteos por CEDI del día destino
            [],                    # topes
        ])
        self._fakear(cur)
        r = self.client.post("/fmc/planeacion/mover-varios",
                             json={"fecha_origen": "2027-01-04", "fecha_destino": "2027-01-06",
                                   "ruta": "R1", "cantidad": 2},
                             headers=self._headers(CUENTA_ADMIN))
        self.assertEqual(r.status_code, 200)
        d = r.json()
        self.assertEqual(d["movidas"], 2)                      # Ana y Caro
        self.assertEqual(d["disponibles"], 3)
        self.assertEqual(d["omitidas_colision"], 1)            # Beto
        self.assertEqual({x["cedula"] for x in d["detalle"]}, {"111", "333"})
        self.assertEqual(d["advertencias"], [])
        # Un UPDATE por paciente movido + sus auditorías.
        self.assertEqual(sum(1 for s in cur.sqls if "UPDATE fmc.programacion_entregas" in s), 2)

    def test_mover_varios_sin_candidatos(self):
        self._fakear(CursorCola(fetchall=[[], [], [], []]))
        r = self.client.post("/fmc/planeacion/mover-varios",
                             json={"fecha_origen": "2027-01-04", "fecha_destino": "2027-01-06",
                                   "ruta": "R9", "cantidad": 4},
                             headers=self._headers(CUENTA_ADMIN))
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.json()["movidas"], 0)

    # ── Semilla (solo ADMIN/ANALISTA, 2026-12-16) ─────────────────────────────
    def test_semilla_cliente_fmc_403(self):
        self._fakear(CursorCola())
        r = self.client.post(
            "/fmc/planeacion/importar-semilla",
            files={"archivo": ("semilla.xlsx", b"x", "application/octet-stream")},
            headers=self._headers(CUENTA_FMC))
        self.assertEqual(r.status_code, 403)

    def test_semilla_rechaza_archivo_no_excel(self):
        # ADMIN bien, pero el contenido no es .xlsx → 422 del importador compartido
        self._fakear(CursorCola())
        r = self.client.post(
            "/fmc/planeacion/importar-semilla",
            files={"archivo": ("semilla.csv", b"cedula,fecha\n1,1/1/2027", "text/csv")},
            headers=self._headers(CUENTA_ADMIN))
        self.assertEqual(r.status_code, 422)

    def test_ultima_semilla_sin_evento(self):
        self._fakear(CursorCola(fetchone=[None]))
        r = self.client.get("/fmc/planeacion/ultima-semilla",
                            headers=self._headers(CUENTA_ADMIN))
        self.assertEqual(r.status_code, 200)
        self.assertFalse(r.json()["encontrada"])

    def test_generar_mes_dry_run_no_toca_bd(self):
        # Dry-run: query del mes base y query de existentes, NADA de INSERT.
        # La 2.ª fila trae ancla 31 (vivió 30/ene recortado): el ancla VIAJA y
        # feb la recorta a 28 (domingo) → retrocede al último hábil 27/feb.
        cur = CursorCola(fetchall=[
            [{"cedula": "12345678", "fecha_entrega": date(2027, 1, 7), "dia_ancla": None, "activo": True},
             {"cedula": "87654321", "fecha_entrega": date(2027, 1, 30), "dia_ancla": 31, "activo": True}],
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
        self.assertEqual(d["resumen"]["a_crear"], 2)
        # 7/ene → 7/feb/2027 que es domingo → corre al lunes 8.
        self.assertEqual(d["a_crear"][0]["fecha_nueva"], "2027-02-08")
        # 30/ene con ancla 31 → 28/feb domingo → 27/feb (último hábil, SIN
        # cruzar a marzo) y el ancla viaja intacta en la entrada.
        self.assertEqual(d["a_crear"][1]["fecha_nueva"], "2027-02-27")
        self.assertEqual(d["a_crear"][1]["dia_ancla"], 31)
        self.assertIn("último día hábil", d["a_crear"][1]["motivo"])
        self.assertFalse(any("INSERT INTO" in s for s in cur.sqls))


if __name__ == "__main__":
    unittest.main()
