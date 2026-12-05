"""Tests del canal EN VIVO (SSE) de /revision (2026-12-05): cálculo del
panel (KPIs del día Colombia + más viejas) y diff de instantáneas de la
flota/cuentas. No se prueba el hilo poller (I/O real): las funciones
puras reciben los docs ya leídos."""
import sys
import types
import unittest
from datetime import datetime, timedelta
from unittest.mock import MagicMock, patch

if "bd.bd_cliente" not in sys.modules:
    _stub = types.ModuleType("bd.bd_cliente")

    class _BDFake(dict):
        def __getitem__(self, clave):
            return self.setdefault(clave, MagicMock())

    _stub.bd_cliente = _BDFake()
    sys.modules["bd.bd_cliente"] = _stub

from bson import ObjectId

from rutas import en_vivo
from rutas.en_vivo import calcular_panel, diff_instantaneas


def _oid_en(dt: datetime) -> ObjectId:
    """ObjectId cuya generation_time es dt (UTC naive, granularidad s)."""
    return ObjectId.from_datetime(dt.replace(microsecond=0))


def _veh(placa, estado, creado_hace_min=None, estado_hace_min=None, usuario=None):
    ahora = datetime.utcnow()
    doc = {"_id": _oid_en(ahora - timedelta(minutes=creado_hace_min or 10000)),
           "placa": placa, "estadoIntegra": estado,
           "fechaEstado": ahora - timedelta(minutes=estado_hace_min or 10000),
           "usuarioIntegra": usuario}
    return doc


class CalcularPanelTests(unittest.TestCase):

    def test_kpis_del_dia_y_conteo_por_estado(self):
        docs = [
            _veh("AAA111", "aprobado", creado_hace_min=1, estado_hace_min=1),
            _veh("BBB222", "aprobado", creado_hace_min=5000),     # aprobada hace días
            _veh("CCC333", "completado_revision"),
            _veh("DDD444", "registro_incompleto"),
            _veh("EEE555", "devuelto", estado_hace_min=30),
            _veh("FFF666", "en_actualizacion"),
            _veh("GGG777", "devuelto", estado_hace_min=5000),     # devuelta hace días
        ]
        panel = calcular_panel(docs)
        k = panel["kpis"]
        self.assertEqual(k["registradas_hoy"], 1)      # solo AAA111 (creada hace 1 min)
        self.assertEqual(k["aprobadas_hoy"], 1)        # aprobada HOY (fechaEstado hoy)
        self.assertEqual(k["devueltas_hoy"], 1)        # EEE555 hoy; GGG777 no
        self.assertEqual(k["en_revision"], 1)
        self.assertEqual(k["pendientes_conductor"], 1)
        self.assertEqual(k["en_actualizacion"], 1)
        self.assertEqual(k["flota_aprobada"], 2)
        self.assertEqual(k["total_flota"], 7)

    def test_demoradas_planas_ordenadas_de_mas_vieja_y_con_usuario(self):
        uid = str(_oid_en(datetime.utcnow()))
        docs = ([_veh(f"V{9 - i:03d}X", "completado_revision", estado_hace_min=60 * (i + 1))
                 for i in range(7)]
                + [_veh("P001X", "registro_incompleto", estado_hace_min=240, usuario=uid)])
        # El «atendió» resuelve el nombre desde baseusuarios/conductores.
        with patch.object(en_vivo, "coleccion_baseusuarios") as fb, \
             patch.object(en_vivo, "coleccion_conductores") as fc:
            fb.find_one.return_value = None
            fc.find_one.return_value = {"nombre": "ANA GOMEZ"}  # actor conductor
            panel = calcular_panel(docs)
        demoradas = panel["demoradas"]
        self.assertEqual(len(demoradas), 8)  # TODAS las que esperan (sin tope de 5)
        # La más vieja primero (V003X lleva 7h esperando), sin actor (nadie
        # la tocó desde el registro).
        self.assertEqual(demoradas[0]["placa"], "V003X")
        self.assertEqual(demoradas[0]["estado"], "completado_revision")
        self.assertIsNone(demoradas[0]["usuario"])
        # La P001X sí trae quién la atendió (actor conductor resuelto).
        p001 = next(d for d in demoradas if d["placa"] == "P001X")
        self.assertEqual(p001["usuario"], "ANA GOMEZ")

    def test_doc_sin_fechaestado_no_explota(self):
        panel = calcular_panel([{"_id": _oid_en(datetime.utcnow()),
                                 "placa": "ZZZ999", "estadoIntegra": "aprobado"}])
        self.assertEqual(panel["kpis"]["flota_aprobada"], 1)
        self.assertEqual(panel["demoradas"], [])


class DiffInstantaneasTests(unittest.TestCase):

    def test_primer_barrido_solo_siembra(self):
        eventos = diff_instantaneas(None, None, [_veh("AAA111", "aprobado")], [])
        self.assertEqual(eventos, [])  # el histórico va en el «hola», no acá

    def test_detecta_placa_nueva_y_cambio_de_estado(self):
        previa = {"AAA111": "completado_revision"}
        actual = [_veh("AAA111", "aprobado", estado_hace_min=1),
                  _veh("NEW001", "registro_incompleto", creado_hace_min=1, estado_hace_min=1)]
        eventos = diff_instantaneas(previa, {}, actual, [])
        tipos = {(e["tipo"], e.get("placa")) for e in eventos}
        self.assertIn(("cambio_estado", "AAA111"), tipos)
        self.assertIn(("nuevo_vehiculo", "NEW001"), tipos)
        cambio = next(e for e in eventos if e["tipo"] == "cambio_estado")
        self.assertEqual(cambio["antes"], "completado_revision")
        self.assertEqual(cambio["estado"], "aprobado")

    def test_detecta_conductor_nuevo_y_placa_eliminada(self):
        cond_id = str(_oid_en(datetime.utcnow()))
        eventos = diff_instantaneas(
            {"VIEJA01": "aprobado"}, {},
            [_veh("NUEVA1", "aprobado")],                       # VIEJA01 desapareció
            [{"_id": cond_id, "nombre": "MARIA RUIZ", "regional": "CALI"}],
        )
        tipos = {e["tipo"] for e in eventos}
        self.assertIn("vehiculo_eliminado", tipos)
        self.assertIn("nuevo_conductor", tipos)
        conductor = next(e for e in eventos if e["tipo"] == "nuevo_conductor")
        self.assertEqual(conductor["nombre"], "MARIA RUIZ")
        self.assertEqual(conductor["regional"], "CALI")

    def test_sin_cambios_sin_eventos(self):
        previa = {"AAA111": "aprobado"}
        actual = [_veh("AAA111", "aprobado")]
        self.assertEqual(diff_instantaneas(previa, {}, actual, []), [])


class FeedRecienteTests(unittest.TestCase):

    def test_feed_mezcla_y_ordena_de_reciente_a_viejo(self):
        veh = [_veh("AAA111", "aprobado", estado_hace_min=5),
               _veh("BBB222", "devuelto", estado_hace_min=120)]
        cond = [{"_id": _oid_en(datetime.utcnow() - timedelta(minutes=10)),
                 "nombre": "PEDRO PEREZ", "regional": "FUNZA"}]
        with patch.object(en_vivo, "coleccion_vehiculos") as fv, \
             patch.object(en_vivo, "coleccion_conductores") as fc:
            fv.find.return_value = veh
            fc.find.return_value = cond
            feed = en_vivo._feed_reciente()
        self.assertEqual([f["tipo"] for f in feed],
                         ["cambio_estado", "nuevo_conductor", "cambio_estado"])
        self.assertEqual(feed[0]["placa"], "AAA111")  # el más reciente primero


if __name__ == "__main__":
    unittest.main()
