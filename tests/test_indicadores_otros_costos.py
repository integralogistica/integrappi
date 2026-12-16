"""(2026-12-16) Tests del submódulo de indicadores de Otros Costos
(GET /otros-costos/indicadores): guard JWT + perfiles, clasificación de
pendientes por área, tiempos por tramo sobre pagadas, docs degradados,
devoluciones/rework y validación del rango de fechas.

La FakeColeccion de test_alta_seguridad no soporta rutas punteadas ni
$gte/$lt (mis queries las usan sobre pago.fecha_pago), por lo que este
archivo trae su propio matcher mínimo + _ColFake.
"""
import unittest
from datetime import timedelta

from bson import ObjectId
from fastapi import FastAPI
from fastapi.testclient import TestClient

from rutas import indicadores_otros_costos, otros_costos, baseusuarios
from rutas.baseusuarios import _crear_token_baseusuario
from rutas.otros_costos import _ahora_utc
from tests.test_alta_seguridad import FakeColeccion

CUENTA_ADMIN = {"_id": ObjectId(), "usuario": "ADMIN.X", "perfil": "ADMIN",
                "nombre": "Admin", "regional": "TODOS", "activo": True,
                "clientes_aprobacion": []}
CUENTA_OPERATIVO = {"_id": ObjectId(), "usuario": "PEDRO.OPERATIVO", "perfil": "OPERATIVO",
                    "nombre": "Pedro", "regional": "BOGOTA", "activo": True,
                    "clientes_aprobacion": []}
CUENTA_VISUALIZADOR = {"_id": ObjectId(), "usuario": "VIZ.01", "perfil": "VISUALIZADOR",
                      "nombre": "Viz", "regional": "TODOS", "activo": True,
                      "clientes_aprobacion": []}


# ── Matcher mínimo para las queries del endpoint ─────────────────────────────

def _valor(d, camino):
    cur = d
    for parte in camino.split("."):
        if not isinstance(cur, dict):
            return None
        cur = cur.get(parte)
    return cur


def _match(d, filtro):
    for campo, esperado in (filtro or {}).items():
        actual = _valor(d, campo)
        if isinstance(esperado, dict):
            if "$gte" in esperado and not (actual is not None and actual >= esperado["$gte"]):
                return False
            if "$lt" in esperado and not (actual is not None and actual < esperado["$lt"]):
                return False
            if "$regex" in esperado:
                import re as _re
                opciones = _re.IGNORECASE if "i" in esperado.get("$options", "") else 0
                if not _re.search(esperado["$regex"], str(actual or ""), opciones):
                    return False
        elif actual != esperado:
            return False
    return True


class _ColFake:
    """Colección mínima: find/count_documents con rutas punteadas y $gte/$lt."""

    def __init__(self, documentos=None):
        self.documents = list(documentos or [])

    def find(self, filtro=None, *a, **k):
        return [d for d in self.documents if _match(d, filtro)]

    def count_documents(self, filtro=None):
        return len([d for d in self.documents if _match(d, filtro)])


def _mov(accion, fecha, rol="COORDINADOR", estado_nuevo=None):
    m = {"accion": accion, "fecha": fecha, "usuario": "U", "nombre_usuario": "N",
         "rol": rol, "observacion": "", "ip": "0.0.0.0"}
    if estado_nuevo is not None:
        m["estado_nuevo"] = estado_nuevo
    return m


class IndicadoresOtrosCostosTests(unittest.TestCase):
    def setUp(self):
        # App con AMBOS routers en el ORDEN de main.py (el indicadores ANTES:
        # si no, GET /otros-costos/{consecutivo} se come el endpoint).
        app = FastAPI()
        app.include_router(indicadores_otros_costos.router)
        app.include_router(otros_costos.router)
        self.client = TestClient(app, raise_server_exceptions=False)

        self._respaldo_usuarios = baseusuarios.coleccion_usuarios
        baseusuarios.coleccion_usuarios = FakeColeccion(
            [dict(CUENTA_ADMIN), dict(CUENTA_OPERATIVO), dict(CUENTA_VISUALIZADOR)])
        self._respaldo_activos = indicadores_otros_costos.col_activos
        self._respaldo_historico = indicadores_otros_costos.col_historico
        indicadores_otros_costos.col_activos = _ColFake([])
        indicadores_otros_costos.col_historico = _ColFake([])
        self.token_admin = _crear_token_baseusuario(CUENTA_ADMIN)
        self.hora = _ahora_utc()

    def tearDown(self):
        baseusuarios.coleccion_usuarios = self._respaldo_usuarios
        indicadores_otros_costos.col_activos = self._respaldo_activos
        indicadores_otros_costos.col_historico = self._respaldo_historico
        otros_costos._actor_oc.set(None)

    def _get(self, cuenta=CUENTA_ADMIN, **params):
        return self.client.get(
            "/otros-costos/indicadores",
            params=params,
            headers={"Authorization": f"Bearer {_crear_token_baseusuario(cuenta)}"},
        )

    # ── Guard y perfiles ──────────────────────────────────────────────────────

    def test_sin_token_rechazado(self):
        self.assertEqual(self.client.get("/otros-costos/indicadores").status_code, 401)

    def test_visualizador_403(self):
        r = self._get(cuenta=CUENTA_VISUALIZADOR)
        self.assertEqual(r.status_code, 403, r.text)

    def test_operativo_200_y_usuario_parametro_ignorado(self):
        """El `usuario=` del query es vestigial: la identidad sale del JWT."""
        r = self._get(cuenta=CUENTA_OPERATIVO, usuario="ADMIN.X")
        self.assertEqual(r.status_code, 200, r.text)

    def test_no_colisiona_con_detalle_por_consecutivo(self):
        """El router debe registrarse ANTES en main.py; la app de setUp replica
        ese orden. Si respondiera /{consecutivo}, daría 404 en vez de 200."""
        r = self._get()
        self.assertEqual(r.status_code, 200, r.text)
        self.assertTrue(r.json()["success"])

    # ── Pendientes por área ──────────────────────────────────────────────────

    def test_clasificacion_pendientes(self):
        h = self.hora
        indicadores_otros_costos.col_activos = _ColFake([
            {"consecutivo": "OC-1", "estado": "borrador", "created_at": h - timedelta(days=3),
             "valor_total": 100},
            {"consecutivo": "OC-2", "estado": "devuelto", "created_at": h - timedelta(days=10),
             "devolucion_info": {"fecha": h - timedelta(days=2)}, "valor_total": 200},
            {"consecutivo": "OC-3", "estado": "pendiente_aprobacion", "created_at": h - timedelta(days=9),
             "historial_movimientos": [
                 _mov("envio_aprobacion", h - timedelta(days=8)),
                 _mov("devolucion", h - timedelta(days=6)),
                 _mov("envio_aprobacion", h - timedelta(days=1)),
             ]},
            {"consecutivo": "OC-4", "estado": "aprobado", "tramite_vulcano": "pendiente",
             "aprobacion": {"fecha": h - timedelta(days=4)}},
            {"consecutivo": "OC-5", "estado": "aprobado", "tramite_vulcano": "ok",
             "aprobacion": {"fecha": h - timedelta(days=6)},
             "tramite_vulcano_info": {"fecha": h - timedelta(days=2)}},
            {"consecutivo": "OC-6", "estado": "rechazado", "created_at": h},
        ])
        r = self._get()
        self.assertEqual(r.status_code, 200, r.text)
        pend = r.json()["data"]["pendientes"]

        self.assertEqual(pend["operativo"]["total"], 2)   # borrador + devuelto
        self.assertEqual(pend["aprobacion"]["total"], 1)
        self.assertEqual(pend["tramite"]["total"], 1)
        self.assertEqual(pend["pago"]["total"], 1)

        # Devuelta cuenta desde la devolución (2d), no desde su creación (10d):
        # promedio del área = (3 + 2) / 2 = 2.5.
        dias = pend["operativo"]["prom_dias"]
        self.assertTrue(2.4 <= dias <= 2.6, f"prom_dias operativo = {dias}")

        # pendiente_aprobación corre desde el ÚLTIMO envío (1d), no el primero (8d).
        dias = pend["aprobacion"]["prom_dias"]
        self.assertTrue(0.9 <= dias <= 1.2, f"prom_dias aprobacion = {dias}")

        # rechazada no suma cola pero se cuenta en devoluciones.
        self.assertEqual(r.json()["data"]["devoluciones"]["rechazadas"], 1)

        # La más antigua del área operativo es el borrador OC-1 (3d > 2d).
        self.assertEqual(pend["operativo"]["mas_antiguas"][0]["consecutivo"], "OC-1")
        self.assertEqual(pend["pago"]["mas_antiguas"][0]["consecutivo"], "OC-5")

    def test_pendientes_no_dependen_del_rango(self):
        indicadores_otros_costos.col_activos = _ColFake([
            {"consecutivo": "OC-1", "estado": "borrador", "created_at": self.hora},
        ])
        r = self._get(fecha_inicio="2026-01-01", fecha_fin="2026-01-31")
        pend = r.json()["data"]["pendientes"]
        self.assertEqual(pend["operativo"]["total"], 1)

    # ── Tiempos por tramo ────────────────────────────────────────────────────

    def _doc_pagada(self, **extra):
        """Ciclo cerrado hacia ATRÁS desde ahora (el pago debe caer dentro del
        rango default de 90 días para que el endpoint lo agregue):
        creación −120h → envío −96h → aprobación −72h → trámite −24h → pago HOY.
        Tramos: 1d / 1d / 2d / 1d — total 5 días."""
        h = self.hora
        doc = {
            "consecutivo": "OC-P1", "estado": "pagado",
            "created_at": h - timedelta(hours=120),
            "valor_total": 500000,
            "datos_servicio": {"cliente": "FRESENIUS KABI"},
            "historial_movimientos": [
                _mov("creacion", h - timedelta(hours=120)),
                _mov("envio_aprobacion", h - timedelta(hours=96)),
                _mov("aprobacion", h - timedelta(hours=72)),
                _mov("tramite_vulcano", h - timedelta(hours=24), rol="ANALISTA",
                     estado_nuevo="ok"),
            ],
            "aprobacion": {"fecha": h - timedelta(hours=72)},
            "tramite_vulcano_info": {"fecha": h - timedelta(hours=24)},
            "pago": {"fecha_pago": h},
        }
        doc.update(extra)
        return doc

    def test_tiempos_por_tramo(self):
        indicadores_otros_costos.col_historico = _ColFake([self._doc_pagada()])
        r = self._get()
        self.assertEqual(r.status_code, 200, r.text)
        tiempos = r.json()["data"]["tiempos"]
        self.assertEqual(tiempos["n_pagadas"], 1)

        por_clave = {e["clave"]: e for e in tiempos["etapas"]}
        # (2026-12-16) Cada tramo se ROTULA con el nombre del ÁREA (regla del
        # usuario: «Pago», no «Trámite → Pago» — roles van en `detalle`).
        self.assertEqual(por_clave["tramite_pago"]["etiqueta"], "Pago")
        self.assertEqual(por_clave["envio_aprobacion"]["etiqueta"], "Aprobación")
        self.assertEqual(por_clave["aprobacion_tramite"]["etiqueta"], "Trámite Vulcano")
        self.assertIn("pago registrado", por_clave["tramite_pago"]["detalle"])
        self.assertIn("Financiero", por_clave["tramite_pago"]["detalle"])
        self.assertEqual(por_clave["creacion_envio"]["prom_dias"], 1.0)
        self.assertEqual(por_clave["envio_aprobacion"]["prom_dias"], 1.0)
        self.assertEqual(por_clave["aprobacion_tramite"]["prom_dias"], 2.0)
        self.assertEqual(por_clave["tramite_pago"]["prom_dias"], 1.0)
        self.assertEqual(por_clave["total"]["prom_dias"], 5.0)

        # Serie mensual: un bucket del mes (colombia) del pago con el total.
        self.assertEqual(len(tiempos["serie_mensual"]), 1)
        self.assertEqual(tiempos["serie_mensual"][0]["n"], 1)
        self.assertEqual(tiempos["serie_mensual"][0]["prom_dias_total"], 5.0)

    def test_doc_degradado_no_rompe(self):
        """Pagada sin aprobacion.fecha y sin evento envío: esos tramos quedan
        con n=0/None, el resto se calcula normal."""
        h = self.hora
        doc = {
            "consecutivo": "OC-VIEJA", "estado": "pagado",
            "created_at": h - timedelta(days=10),
            "pago": {"fecha_pago": h},
            "historial_movimientos": [_mov("tramite_vulcano", h - timedelta(days=2), rol="ANALISTA")],
        }
        indicadores_otros_costos.col_historico = _ColFake([doc])
        r = self._get()
        self.assertEqual(r.status_code, 200, r.text)
        por_clave = {e["clave"]: e for e in r.json()["data"]["tiempos"]["etapas"]}
        self.assertEqual(por_clave["creacion_envio"]["n"], 0)
        self.assertIsNone(por_clave["creacion_envio"]["prom_dias"])
        self.assertEqual(por_clave["envio_aprobacion"]["n"], 0)
        self.assertEqual(por_clave["aprobacion_tramite"]["n"], 0)
        self.assertEqual(por_clave["tramite_pago"]["n"], 1)  # evento trámite −2d → 2 días
        self.assertEqual(por_clave["tramite_pago"]["prom_dias"], 2.0)
        self.assertEqual(por_clave["total"]["prom_dias"], 10.0)

    def test_devuelta_y_reenviada_usa_ultimo_envio(self):
        """Dos envíos (devolución en el medio): envío→aprobación usa el último."""
        h = self.hora
        doc = self._doc_pagada()
        doc["historial_movimientos"] = [
            _mov("creacion", h - timedelta(hours=120)),
            _mov("envio_aprobacion", h - timedelta(hours=96)),
            _mov("devolucion", h - timedelta(hours=80), rol="CONTROL"),
            _mov("envio_aprobacion", h - timedelta(hours=72)),
            _mov("aprobacion", h - timedelta(hours=48)),
            _mov("tramite_vulcano", h - timedelta(hours=24), rol="ANALISTA", estado_nuevo="ok"),
        ]
        doc["aprobacion"]["fecha"] = h - timedelta(hours=48)
        indicadores_otros_costos.col_historico = _ColFake([doc])
        r = self._get()
        por_clave = {e["clave"]: e for e in r.json()["data"]["tiempos"]["etapas"]}
        # Primer envío para creación→envío; ÚLTIMO para envío→aprobación (24h).
        self.assertEqual(por_clave["creacion_envio"]["prom_dias"], 1.0)
        self.assertEqual(por_clave["envio_aprobacion"]["prom_dias"], 1.0)

    # ── Devoluciones / rework ────────────────────────────────────────────────

    def test_devoluciones_y_rework(self):
        doc = self._doc_pagada()
        doc["historial_movimientos"].insert(2, _mov("devolucion", self.hora - timedelta(hours=90), rol="CONTROL"))
        doc["historial_movimientos"].insert(3, _mov("devolucion", self.hora - timedelta(hours=80), rol="ANALISTA"))
        limpia = self._doc_pagada(consecutivo="OC-P2")
        indicadores_otros_costos.col_historico = _ColFake([doc, limpia])
        r = self._get()
        dev = r.json()["data"]["devoluciones"]
        self.assertEqual(dev["con_devolucion"], 1)
        self.assertEqual(dev["eventos_devolucion"], 2)
        por_rol = {x["rol"]: x["eventos"] for x in dev["por_rol"]}
        self.assertEqual(por_rol.get("CONTROL"), 1)
        self.assertEqual(por_rol.get("ANALISTA"), 1)
        # Rework: ambas pagadas tienen ciclo 5 días — con y sin devolución.
        self.assertEqual(dev["prom_dias_total_con_devolucion"], 5.0)
        self.assertEqual(dev["prom_dias_total_sin_devolucion"], 5.0)

    # ── Filtros y validación del rango ───────────────────────────────────────

    def test_filtro_rango_por_fecha_de_pago(self):
        indicadores_otros_costos.col_historico = _ColFake([self._doc_pagada()])
        # El pago es HOY: un rango del pasado lejano lo excluye de tiempos.
        r = self._get(fecha_inicio="2026-01-01", fecha_fin="2026-01-15")
        self.assertEqual(r.json()["data"]["tiempos"]["n_pagadas"], 0)
        # Pero el default (últimos 90 días) sí lo incluye.
        r = self._get()
        self.assertEqual(r.json()["data"]["tiempos"]["n_pagadas"], 1)

    def test_filtro_cliente_regex(self):
        indicadores_otros_costos.col_historico = _ColFake([self._doc_pagada()])
        # El cliente del doc es "FRESENIUS KABI": el regex insensible a mayúsculas
        # lo encuentra y otro cliente lo excluye de tiempos (pendientes intactos).
        r = self._get(cliente="kabi")
        self.assertEqual(r.status_code, 200, r.text)
        self.assertEqual(r.json()["data"]["filtro"]["cliente"], "kabi")
        self.assertEqual(r.json()["data"]["tiempos"]["n_pagadas"], 1)
        r = self._get(cliente="DAVITA")
        self.assertEqual(r.json()["data"]["tiempos"]["n_pagadas"], 0)

    def test_rango_invalido_400(self):
        self.assertEqual(self._get(fecha_inicio="2026-12-01", fecha_fin="2026-01-01").status_code, 400)
        self.assertEqual(
            self._get(fecha_inicio="2020-01-01", fecha_fin="2026-12-16").status_code, 400)  # > 730 días
        self.assertEqual(self._get(fecha_inicio="31/12/2026").status_code, 400)  # formato malo


if __name__ == "__main__":
    unittest.main()
