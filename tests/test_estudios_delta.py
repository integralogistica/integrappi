"""Corrida DELTA de estudios (2026-12-10, pedido del usuario): cuando cambia
un actor de la ficha (p. ej. reemplazan al conductor), NO re-pagar toda la
corrida — heredar los estudios finalizados vigentes y consultar solo lo nuevo.

Cubre:
- calcular_delta: conductor nuevo → 1 nuevo + 3 heredados; sin cambios → 0
  nuevos; estudio vencido → se re-consulta; roles que cambiaron → se
  re-consulta; sin corrida previa → todos nuevos; placa inexistente → None.
- disparar_estudios_delta: hereda marcados `reutilizado_delta`, ejecuta SOLO
  los nuevos, no extiende la vigencia de lo heredado, audita la corrida.
- POST /disparar?delta=true: 404 placa, 422 sin heredables, 409 sin cambios,
  200 con conteos.
- GET /estudios-seguridad/{placa}: incluye el resumen `delta`.
"""
import sys
import types
import unittest
from datetime import datetime, timedelta
from unittest.mock import MagicMock, patch

# Atlas es inalcanzable intermitentemente desde la red local (SRV/DNS) y
# estos tests NO necesitan Mongo real (toda colección se parchea por test).
if "bd.bd_cliente" not in sys.modules:
    _stub = types.ModuleType("bd.bd_cliente")

    class _BDFake(dict):
        def __getitem__(self, clave):
            return self.setdefault(clave, MagicMock())

    _stub.bd_cliente = _BDFake()
    sys.modules["bd.bd_cliente"] = _stub

from fastapi import FastAPI
from fastapi.testclient import TestClient

from rutas import vehiculos
from Funciones import estudios_automaticos


def cliente_de_prueba() -> TestClient:
    app = FastAPI()
    app.include_router(vehiculos.ruta_vehiculos)
    return TestClient(app, raise_server_exceptions=False)


class FakeColeccion:
    """Falsa colección vehiculos (subconjunto del patrón de
    test_estudios_automaticos: find_one/find + $set/$push con $each/$slice)."""

    def __init__(self, documentos=None):
        self.documents = list(documentos or [])

    def find_one(self, query, *args, **kwargs):
        return next((d for d in self.documents if d.get("placa") == query.get("placa")),
                    None)

    def find(self, filtro=None, *args, **kwargs):
        return list(self.documents)

    def update_one(self, filtro, cambio, array_filters=None):
        for d in self.documents:
            if d.get("placa") != filtro.get("placa"):
                continue
            if "$set" in cambio:
                for k, v in cambio["$set"].items():
                    d[k] = v
            if "$push" in cambio:
                for k, v in cambio["$push"].items():
                    if isinstance(v, dict) and "$each" in v:
                        actual = d.setdefault(k, [])
                        actual[0:0] = v["$each"]
                        tope = v.get("$slice")
                        if isinstance(tope, int) and tope > 0:
                            del actual[tope:]


def _ficha(placa="ABC123", **extra):
    """Ficha CON un conductor ya reemplazado: la corrida vigente estudió al
    conductor VIEJO (1104544553) y la ficha trae al NUEVO (1030596312)."""
    doc = {
        "placa": placa,
        "condCedulaCiudadania": "1030596312",
        "propDocumento": "1193211417",
        "tenedDocumento": "52068536",
        "estudiosVigencia": {"desde": datetime.utcnow() - timedelta(days=1),
                             "vence": datetime.utcnow() + timedelta(days=360)},
    }
    doc.update(extra)
    return doc


def _estudio_finalizado(**extra):
    e = {"id": "e" + str(extra.get("cedula") or extra.get("placa") or
                       extra.get("nit") or "")[-4:],
         "tipo": "persona", "estado": "finalizado",
         "cedula": "1104544553", "roles": ["conductor"],
         "reporte_id": "rep-" + str(extra.get("cedula", "x")),
         "finalizado_en": datetime.utcnow() - timedelta(days=1)}
    e.update(extra)
    return e


def _corrida_del_conductor_viejo():
    """Corrida típica: conductor viejo + propietario + tenedor + vehículo,
    todos finalizados ayer."""
    return [
        _estudio_finalizado(cedula="1104544553", roles=["conductor"], reporte_id="rep-cond-viejo"),
        _estudio_finalizado(cedula="1193211417", roles=["propietario"], reporte_id="rep-prop"),
        _estudio_finalizado(cedula="52068536", roles=["tenedor"], reporte_id="rep-ten"),
        _estudio_finalizado(tipo="vehiculo", placa="ABC123", cedula=None,
                            cedula_propietario="1193211417", reporte_id="rep-veh"),
    ]


class CalcularDeltaTests(unittest.TestCase):

    def test_conductor_reemplazado_hereda_tres_y_consulta_uno(self):
        veh = _ficha(estudiosSeguridadAuto=_corrida_del_conductor_viejo())
        fake = FakeColeccion([veh])
        with patch.object(estudios_automaticos, "coleccion_vehiculos", fake):
            plan = estudios_automaticos.calcular_delta("ABC123")
        self.assertEqual(len(plan["nuevos"]), 1)
        self.assertEqual(plan["nuevos"][0]["cedula"], "1030596312")
        self.assertEqual(len(plan["heredados"]), 3)  # prop + ten + vehículo

    def test_sin_cambios_no_hay_nuevos(self):
        veh = _ficha(condCedulaCiudadania="1104544553",
                     estudiosSeguridadAuto=_corrida_del_conductor_viejo())
        with patch.object(estudios_automaticos, "coleccion_vehiculos",
                          FakeColeccion([veh])):
            plan = estudios_automaticos.calcular_delta("ABC123")
        self.assertEqual(plan["nuevos"], [])
        self.assertEqual(len(plan["heredados"]), 4)

    def test_heredado_vencido_se_reconsulta(self):
        corrida = _corrida_del_conductor_viejo()
        # Propietario estudiado hace 13 meses (vigencia default 12).
        corrida[1]["finalizado_en"] = datetime.utcnow() - timedelta(days=395)
        veh = _ficha(condCedulaCiudadania="1104544553", estudiosSeguridadAuto=corrida)
        with patch.object(estudios_automaticos, "coleccion_vehiculos",
                          FakeColeccion([veh])):
            plan = estudios_automaticos.calcular_delta("ABC123")
        cedulas_nuevas = {s.get("cedula") for s in plan["nuevos"]}
        self.assertIn("1193211417", cedulas_nuevas)
        self.assertNotIn("1104544553", cedulas_nuevas)  # conductor viejo sí hereda

    def test_misma_cedula_con_roles_cambiados_no_hereda(self):
        # El conductor viejo resulta siendo TAMBIÉN el tenedor nuevo → el
        # estudio heredado no representaría la ficha actual.
        corrida = _corrida_del_conductor_viejo()
        veh = _ficha(condCedulaCiudadania="1104544553",
                     tenedDocumento="1104544553", estudiosSeguridadAuto=corrida)
        with patch.object(estudios_automaticos, "coleccion_vehiculos",
                          FakeColeccion([veh])):
            plan = estudios_automaticos.calcular_delta("ABC123")
        claves_nuevas = {s["clave"] for s in plan["nuevos"]}
        self.assertIn("persona:1104544553", claves_nuevas)

    def test_sin_corrida_previa_todo_es_nuevo(self):
        veh = _ficha()
        with patch.object(estudios_automaticos, "coleccion_vehiculos",
                          FakeColeccion([veh])):
            plan = estudios_automaticos.calcular_delta("ABC123")
        self.assertEqual(len(plan["nuevos"]), 4)
        self.assertEqual(plan["heredados"], [])

    def test_placa_inexistente(self):
        with patch.object(estudios_automaticos, "coleccion_vehiculos",
                          FakeColeccion([])):
            self.assertIsNone(estudios_automaticos.calcular_delta("XXX000"))


class DispararDeltaTests(unittest.TestCase):

    def test_hereda_marcados_y_ejecuta_solo_los_nuevos(self):
        import asyncio
        veh = _ficha(estudiosSeguridadAuto=_corrida_del_conductor_viejo())
        fake = FakeColeccion([veh])
        ejecutados = []

        async def ejecutar_fake(placa, sujetos):
            ejecutados.extend(sujetos)

        with patch.object(estudios_automaticos, "coleccion_vehiculos", fake), \
             patch.object(estudios_automaticos, "_configurado", lambda: True), \
             patch.object(estudios_automaticos, "_ejecutar_estudios", ejecutar_fake):
            asyncio.run(estudios_automaticos.disparar_estudios_delta("ABC123", "DIANA"))

        corrida = fake.find_one({"placa": "ABC123"})["estudiosSeguridadAuto"]
        self.assertEqual(len(corrida), 4)
        heredados = [e for e in corrida if e.get("reutilizado_delta")]
        self.assertEqual(len(heredados), 3)
        # El heredado conserva SU reporte (no se re-consultó) y el sello nuevo.
        self.assertTrue(all(e["estado"] == "finalizado" and e["reporte_id"] for e in heredados))
        self.assertTrue(all(e["canal"] == "manual" and e["disparado_por"] == "DIANA"
                            for e in corrida))
        pendientes = [e for e in corrida if e["estado"] == "pendiente"]
        self.assertEqual([e.get("cedula") for e in pendientes], ["1030596312"])
        # SOLO el conductor nuevo fue al proveedor.
        self.assertEqual([s["cedula"] for s in ejecutados], ["1030596312"])
        # La corrida anterior quedó en el historial (trazabilidad).
        self.assertEqual(len(fake.find_one({"placa": "ABC123"})["historialEstudios"]), 1)

    def test_no_extiende_la_vigencia_de_lo_heredado(self):
        import asyncio
        veh = _ficha(estudiosSeguridadAuto=_corrida_del_conductor_viejo())
        # La corrida vence PRONTO (100 días, antes que los N meses de una
        # corrida nueva): el delta no puede estirar la vida de lo heredado.
        vence_previo = datetime.utcnow() + timedelta(days=100)
        veh["estudiosVigencia"]["vence"] = vence_previo
        fake = FakeColeccion([veh])

        async def ejecutar_fake(placa, sujetos):
            pass

        with patch.object(estudios_automaticos, "coleccion_vehiculos", fake), \
             patch.object(estudios_automaticos, "_configurado", lambda: True), \
             patch.object(estudios_automaticos, "_ejecutar_estudios", ejecutar_fake):
            asyncio.run(estudios_automaticos.disparar_estudios_delta("ABC123"))
        self.assertEqual(fake.find_one({"placa": "ABC123"})["estudiosVigencia"]["vence"],
                         vence_previo)

    def test_audita_la_corrida_delta(self):
        import asyncio
        veh = _ficha(estudiosSeguridadAuto=_corrida_del_conductor_viejo())
        fake = FakeColeccion([veh])

        async def ejecutar_fake(placa, sujetos):
            pass

        with patch.object(estudios_automaticos, "coleccion_vehiculos", fake), \
             patch.object(estudios_automaticos, "_configurado", lambda: True), \
             patch.object(estudios_automaticos, "_ejecutar_estudios", ejecutar_fake):
            asyncio.run(estudios_automaticos.disparar_estudios_delta("ABC123", "LUISA"))
        auditoria = fake.find_one({"placa": "ABC123"})["auditoriaVehiculo"]
        self.assertEqual(auditoria[-1]["accion"], "estudios_consultados")
        self.assertIn("corrida delta", auditoria[-1]["detalle"])
        self.assertEqual(auditoria[-1]["actor"], "LUISA")


class EndpointDeltaTests(unittest.TestCase):

    def setUp(self):
        self.cliente = cliente_de_prueba()

    def test_placa_inexistente(self):
        with patch.object(vehiculos, "coleccion_vehiculos", FakeColeccion([])):
            r = self.cliente.post("/vehiculos/estudios-seguridad/XXX000/disparar",
                                  params={"delta": True})
        self.assertEqual(r.status_code, 404)

    def test_sin_heredables_rechaza(self):
        veh = _ficha()  # sin corrida previa: nada que heredar
        fake = FakeColeccion([veh])
        with patch.object(vehiculos, "coleccion_vehiculos", fake), \
             patch.object(estudios_automaticos, "coleccion_vehiculos", fake):
            r = self.cliente.post("/vehiculos/estudios-seguridad/ABC123/disparar",
                                  params={"delta": True})
        self.assertEqual(r.status_code, 422)

    def test_sin_cambios_rechaza(self):
        veh = _ficha(condCedulaCiudadania="1104544553",
                     estudiosSeguridadAuto=_corrida_del_conductor_viejo())
        fake = FakeColeccion([veh])
        with patch.object(vehiculos, "coleccion_vehiculos", fake), \
             patch.object(estudios_automaticos, "coleccion_vehiculos", fake):
            r = self.cliente.post("/vehiculos/estudios-seguridad/ABC123/disparar",
                                  params={"delta": True})
        self.assertEqual(r.status_code, 409)

    def test_happy_path_con_conteos(self):
        import asyncio

        async def delta_fake(placa, actor=None):
            pass

        veh = _ficha(estudiosSeguridadAuto=_corrida_del_conductor_viejo())
        with patch.object(vehiculos, "coleccion_vehiculos", FakeColeccion([veh])), \
             patch.object(estudios_automaticos, "coleccion_vehiculos",
                          FakeColeccion([veh])), \
             patch.object(estudios_automaticos, "disparar_estudios_delta", delta_fake), \
             patch("asyncio.create_task", lambda coro: coro.close() if coro else None):
            r = self.cliente.post("/vehiculos/estudios-seguridad/ABC123/disparar",
                                  params={"delta": True, "usuario": "DIANA"})
        self.assertEqual(r.status_code, 200)
        self.assertIn("1 consulta(s)", r.json()["message"])
        self.assertIn("3 estudio(s) heredado(s)", r.json()["message"])

    def test_get_incluye_resumen_delta(self):
        veh = _ficha(estudiosSeguridadAuto=_corrida_del_conductor_viejo())
        with patch.object(vehiculos, "coleccion_vehiculos", FakeColeccion([veh])):
            r = self.cliente.get("/vehiculos/estudios-seguridad/ABC123")
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.json()["delta"], {"nuevos": 1, "heredados": 3})


if __name__ == "__main__":
    unittest.main(verbosity=2)
