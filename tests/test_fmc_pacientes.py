"""Tests del módulo FMC Pacientes (2026-12): diff de campos, validaciones de
cédula/fecha, parseo Excel tolerante y permisos por perfil (CLIENTE_FMC no
edita programación ni ve auditoría). Las queries SQL se cubren con el e2e
manual (no hay fixture PostgreSQL local — misma decisión que tests/fin)."""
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

from rutas import otros_costos, baseusuarios, fmc_pacientes
from rutas.baseusuarios import _crear_token_baseusuario
from tests.test_alta_seguridad import FakeColeccion


def cliente_de_prueba(router) -> TestClient:
    app = FastAPI()
    app.include_router(router)
    return TestClient(app, raise_server_exceptions=False)


class CursorFake:
    """Cursor mínimo: COUNT → {'n': 0}; SELECT → filas inyectadas."""
    def __init__(self, filas=None):
        self.filas = filas or []
        self.sqls = []

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql, params=None):
        self.sqls.append(sql)

    def fetchone(self):
        return {"n": 0}

    def fetchall(self):
        return self.filas


class ConexionFake:
    def __init__(self, filas=None):
        self._cur = CursorFake(filas)

    def cursor(self, cursor_factory=None):
        return self._cur

    def commit(self):
        pass


class TestDiffCampos(unittest.TestCase):
    def test_sin_cambios(self):
        self.assertEqual(fmc_pacientes._diff_campos({"a": 1, "b": "x"}, {"a": 1, "b": "x"}), [])

    def test_cambio_valor(self):
        cambios = fmc_pacientes._diff_campos({"a": 1}, {"a": 2})
        self.assertEqual(cambios, [{"campo": "a", "valor_anterior": 1, "valor_nuevo": 2}])

    def test_campo_nuevo_y_eliminado(self):
        cambios = fmc_pacientes._diff_campos({"a": 1}, {"b": 2})
        self.assertEqual(
            {(c["campo"], c["valor_anterior"], c["valor_nuevo"]) for c in cambios},
            {("a", 1, None), ("b", None, 2)},
        )

    def test_float_entero_no_es_cambio(self):
        self.assertEqual(fmc_pacientes._diff_campos({"a": 1}, {"a": 1.0}), [])

    def test_ignora_columnas_de_sistema(self):
        cambios = fmc_pacientes._diff_campos(
            {"nombre": "X", "id": 1, "actualizado_por": "A"},
            {"nombre": "X", "id": 2, "actualizado_por": "B"},
        )
        self.assertEqual(cambios, [])


class TestValidaciones(unittest.TestCase):
    def test_cedula_valida_normaliza(self):
        self.assertEqual(fmc_pacientes._validar_cedula(" 1.234.567 "), "1234567")

    def test_cedula_corta_rechazada(self):
        with self.assertRaises(HTTPException) as ctx:
            fmc_pacientes._validar_cedula("123")
        self.assertEqual(ctx.exception.status_code, 422)

    def test_cedula_con_letras_se_normaliza(self):
        # Igual que cuentas_placa: se eliminan los no-dígitos (puntos, comas).
        self.assertEqual(fmc_pacientes._validar_cedula("12.345.678"), "12345678")

    def test_fecha_formatos(self):
        self.assertEqual(fmc_pacientes._parsear_fecha("2027-01-04"), date(2027, 1, 4))
        self.assertEqual(fmc_pacientes._parsear_fecha("04/01/2027"), date(2027, 1, 4))
        self.assertEqual(fmc_pacientes._parsear_fecha("04-01-2027"), date(2027, 1, 4))

    def test_fecha_excel_datetime(self):
        from datetime import datetime
        self.assertEqual(
            fmc_pacientes._parsear_fecha(datetime(2027, 2, 1, 10, 30)), date(2027, 2, 1)
        )

    def test_fecha_basura_rechazada(self):
        with self.assertRaises(HTTPException) as ctx:
            fmc_pacientes._parsear_fecha("mañana")
        self.assertEqual(ctx.exception.status_code, 422)

    def test_norm_col_tolerante(self):
        self.assertEqual(fmc_pacientes._norm_col("  Dirección  Paciente "), "direccion paciente")
        self.assertEqual(fmc_pacientes._norm_col("FECHA\tENTREGA"), "fecha entrega")

    def test_celda_texto_float_entero(self):
        self.assertEqual(fmc_pacientes._celda_texto(1.23e8), "123000000")
        self.assertEqual(fmc_pacientes._celda_texto(None), "")
        self.assertEqual(fmc_pacientes._celda_texto(" X "), "X")

    def test_localizar_columnas_con_acentos_y_alias(self):
        columnas = fmc_pacientes._localizar_columnas(
            [("SEDE", "NOMBRE PACIENTE", "CÉDULA", "DIRECCIÓN", "DIVIPOLA",
              "DEPARTAMENTO", "MUNICIPIO", "POBLACIÓN", "RUTA", "CEDI", "CELULAR")]
        )
        self.assertEqual(set(columnas.keys()),
                         {"sede", "nombre", "cedula", "direccion", "divipola",
                          "departamento", "municipio", "poblacion", "ruta", "cedi", "celular"})

    def test_divipola_valida_normaliza(self):
        self.assertEqual(fmc_pacientes._validar_divipola(" 11.001 "), "11001")

    def test_divipola_corta_o_sucia_rechazada(self):
        with self.assertRaises(HTTPException) as ctx:
            fmc_pacientes._validar_divipola("12")
        self.assertEqual(ctx.exception.status_code, 422)
        with self.assertRaises(HTTPException):
            fmc_pacientes._validar_divipola("")

    def test_leadtime(self):
        self.assertEqual(fmc_pacientes._leadtime("3", "Leadtime URG"), 3)
        self.assertEqual(fmc_pacientes._leadtime(2.0, "Leadtime URG"), 2)
        self.assertIsNone(fmc_pacientes._leadtime("", "Leadtime URG"))
        self.assertIsNone(fmc_pacientes._leadtime(None, "Leadtime URG"))
        with self.assertRaises(HTTPException):
            fmc_pacientes._leadtime("-1", "Leadtime URG")
        with self.assertRaises(HTTPException):
            fmc_pacientes._leadtime("mañana", "Leadtime URG")

    def test_sets_de_permisos(self):
        # El cliente entra al módulo pero NO a la programación ni a la auditoría.
        self.assertIn("CLIENTE_FMC", fmc_pacientes.PERFILES_FMC)
        self.assertNotIn("CLIENTE_FMC", fmc_pacientes.PERFILES_PROG)
        self.assertTrue(fmc_pacientes.PERFILES_PROG < fmc_pacientes.PERFILES_FMC)


class TestAutoasignacionRuta(unittest.TestCase):
    """(2026-12-16) Al NACER un paciente entra a su ruta: día con MENOS
    pacientes del PRIMER mes con días (empate → el más temprano)."""

    def test_mismo_mes_dia_con_menos_pacientes(self):
        from bd.bd_fmc import _elegir_dia_ruta
        dias = [(date(2027, 1, 5), 40), (date(2027, 1, 12), 12), (date(2027, 1, 19), 25)]
        self.assertEqual(_elegir_dia_ruta(dias), (date(2027, 1, 12), 12))

    def test_empate_elige_el_mas_temprano(self):
        from bd.bd_fmc import _elegir_dia_ruta
        dias = [(date(2027, 1, 19), 12), (date(2027, 1, 5), 12), (date(2027, 1, 12), 12)]
        self.assertEqual(_elegir_dia_ruta(dias)[0], date(2027, 1, 5))

    def test_solo_el_primer_mes_con_dias(self):
        # Ruta con días solo en febrero → el día con menos de FEBRERO.
        from bd.bd_fmc import _elegir_dia_ruta
        dias = [(date(2027, 2, 3), 30), (date(2027, 2, 10), 8)]
        self.assertEqual(_elegir_dia_ruta(dias)[0], date(2027, 2, 10))

    def test_vacio_none(self):
        from bd.bd_fmc import _elegir_dia_ruta
        self.assertIsNone(_elegir_dia_ruta([]))


CUENTA_ADMIN = {"_id": ObjectId(), "usuario": "ADMIN.X", "perfil": "ADMIN",
                "nombre": "Admin", "regional": "TODOS", "activo": True}
CUENTA_FMC = {"_id": ObjectId(), "usuario": "FMC.Y", "perfil": "CLIENTE_FMC",
              "nombre": "Cliente FMC", "regional": "", "activo": True}
CUENTA_FINANCIERO = {"_id": ObjectId(), "usuario": "FIN.Z", "perfil": "FINANCIERO",
                     "nombre": "Fin", "regional": "", "activo": True}


class TestPermisosRouter(unittest.TestCase):
    """Endpoints con JWT real (patrón test_guard_routers_operativos) y PG fakeado."""
    def setUp(self):
        self._respaldo = baseusuarios.coleccion_usuarios
        baseusuarios.coleccion_usuarios = FakeColeccion(
            [dict(CUENTA_ADMIN), dict(CUENTA_FMC), dict(CUENTA_FINANCIERO)])
        self._conn_backup = fmc_pacientes._conexion
        self._schema_backup = fmc_pacientes._asegurar_schema_fmc
        fmc_pacientes._conexion = lambda: _conexion_cm()
        fmc_pacientes._asegurar_schema_fmc = lambda: None
        self.client = cliente_de_prueba(fmc_pacientes.router)

    def tearDown(self):
        baseusuarios.coleccion_usuarios = self._respaldo
        otros_costos._actor_oc.set(None)
        fmc_pacientes._conexion = self._conn_backup
        fmc_pacientes._asegurar_schema_fmc = self._schema_backup

    def _headers(self, cuenta):
        return {"Authorization": f"Bearer {_crear_token_baseusuario(cuenta)}"}

    def test_listar_cliente_fmc_ok(self):
        r = self.client.get("/fmc/pacientes/", headers=self._headers(CUENTA_FMC))
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.json()["items"], [])

    def test_listar_sin_token_401(self):
        r = self.client.get("/fmc/pacientes/")
        self.assertEqual(r.status_code, 401)

    def test_listar_perfil_ajeno_403(self):
        r = self.client.get("/fmc/pacientes/", headers=self._headers(CUENTA_FINANCIERO))
        self.assertEqual(r.status_code, 403)

    def test_listar_admin_ok(self):
        r = self.client.get("/fmc/pacientes/", headers=self._headers(CUENTA_ADMIN))
        self.assertEqual(r.status_code, 200)

    def test_programacion_agregar_cliente_fmc_403(self):
        r = self.client.post(
            "/fmc/pacientes/programacion/agregar",
            json={"cedula": "12345678", "fecha_entrega": "2027-01-04"},
            headers=self._headers(CUENTA_FMC),
        )
        self.assertEqual(r.status_code, 403)

    def test_auditoria_cliente_fmc_403(self):
        r = self.client.get("/fmc/pacientes/auditoria", headers=self._headers(CUENTA_FMC))
        self.assertEqual(r.status_code, 403)

    def test_plantillas_con_token(self):
        # Las plantillas no tocan la BD de datos (solo generan el xlsx).
        r = self.client.get("/fmc/pacientes/plantilla", headers=self._headers(CUENTA_FMC))
        self.assertEqual(r.status_code, 200)
        r = self.client.get("/fmc/pacientes/programacion/plantilla", headers=self._headers(CUENTA_ADMIN))
        self.assertEqual(r.status_code, 200)


class _conexion_cm:
    """Context manager que imita `with _conexion() as conn`."""
    def __init__(self):
        self._conn = ConexionFake()

    def __enter__(self):
        return self._conn

    def __exit__(self, *a):
        return False


if __name__ == "__main__":
    unittest.main()
