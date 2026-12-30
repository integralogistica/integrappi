"""Tests del segmento «Pendientes» del OT (2026-11-10): las guías EN CURSO
(sin fecha de entrega) ya NO se juzgan contra HOY — van a los segmentos
Pendientes / Pendientes vencidas y quedan FUERA del % OT (ot viaja None).
Las en curso CON novedad (reporte Siscore o justificada manual) siguen
auto-cumpliendo («Con novedad»)."""
import sys
import types
import unittest
from datetime import date, timedelta
from unittest.mock import MagicMock, patch

if "bd.bd_cliente" not in sys.modules:
    _stub = types.ModuleType("bd.bd_cliente")

    class _BDFake(dict):
        def __getitem__(self, clave):
            return self.setdefault(clave, MagicMock())

    _stub.bd_cliente = _BDFake()
    sys.modules["bd.bd_cliente"] = _stub

from rutas import indicadores_cliente


def _fila_ot(**extra) -> dict:
    """Fila CARGA de Bogotá (tiempos BOGOTA DC = 1 día hábil)."""
    fila = {
        "guia": "999123",
        "nombre_cliente": "FRESENIUS KABI",
        "destinatario": "CLINICA X",
        "ciudad_destino": "BOGOTA DC - BOGOTA DC",
        "ciudad_origen": "",
        "estado": "ENTREGADA",
        "fecha_emision": "2026-11-01",
        "fecha_entrega": "2026-11-10",
    }
    fila.update(extra)
    return fila


class CalcularOTPendientesTests(unittest.TestCase):
    """Parchea los mapas de tablas (nada de Mongo) y llama _calcular_ot_filas."""

    def _calcular(self, fila: dict, novedades: dict | None = None, anuladas: dict | None = None) -> dict:
        with patch.object(indicadores_cliente, "_mapa_citas_agendadas", lambda: {}), \
             patch.object(indicadores_cliente, "_mapa_citas_entrega", lambda: {}), \
             patch.object(indicadores_cliente, "_mapa_novedades_siscore", lambda: novedades or {}), \
             patch.object(indicadores_cliente, "_mapa_guias_anuladas", lambda: anuladas or {}), \
             patch.object(indicadores_cliente, "_mapa_tiempos_carga",
                          lambda: {"par": {}, "mun": {"BOGOTA DC": 1}}), \
             patch.object(indicadores_cliente, "_mapa_tiempos_st", lambda: {"par": {}, "mun": {}}), \
             patch.object(indicadores_cliente, "_ciudad_y_dpto",
                          lambda f, usar_origen: ("BOGOTA DC", "CUNDINAMARCA")):
            indicadores_cliente._calcular_ot_filas([fila])
        return fila

    def test_en_curso_sin_vencer_es_pendiente(self):
        """Emitida HOY + 1 día de promesa → aún en plazo: pendiente, NO vencida,
        sin veredicto (fuera del % OT)."""
        fila = self._calcular(_fila_ot(
            fecha_emision=date.today().isoformat(), fecha_entrega=None,
        ))
        self.assertTrue(fila["ot_pendiente"])
        self.assertFalse(fila["ot_pendiente_vencida"])
        self.assertIsNone(fila["ot"])  # antes: 1 (juzgada contra HOY)

    def test_en_curso_vencida_es_pendiente_vencida(self):
        """Emitida hace meses, sin entrega → ya pasó la promesa: pendiente
        VENCIDA, pero sigue sin veredicto (fuera del % OT)."""
        fila = self._calcular(_fila_ot(
            fecha_emision="2026-01-05", fecha_entrega=None,
        ))
        self.assertTrue(fila["ot_pendiente"])
        self.assertTrue(fila["ot_pendiente_vencida"])
        self.assertIsNone(fila["ot"])  # antes: 0 (juzgada contra HOY)

    def test_entregada_tarde_sigue_sin_cambios(self):
        """Sin regresión: entregada después de la promesa → ot=0, no pendiente."""
        fila = self._calcular(_fila_ot())  # emitida 01, entregada 10, promesa ~02
        self.assertFalse(fila["ot_pendiente"])
        self.assertEqual(fila["ot"], 0)

    def test_en_curso_con_novedad_sigue_cumpliendo(self):
        """En curso CON reporte de Siscore → auto-cumple («Con novedad»): la
        precedencia la resuelven los consumidores (novedad > pendiente)."""
        fila = self._calcular(
            _fila_ot(fecha_emision="2026-01-05", fecha_entrega=None),
            novedades={"999123": "REHUSADO"},
        )
        self.assertTrue(fila["cumple_novedad"])
        self.assertTrue(fila["ot_pendiente"])  # es en curso…
        # …pero la clasificación de _serie_ot la manda a conNovedad (ver abajo)
        bucket = indicadores_cliente._serie_ot([fila], 7)[0]
        self.assertEqual(bucket["conNovedad"], 1)
        self.assertEqual(bucket["pendientes"], 0)
        self.assertEqual(bucket["pendientesVencidas"], 0)

    def test_anulada_auto_cumple_como_novedad(self):
        """(2026-11-10, caso 801232571) Guía ANULADA sin entrega: NO va a
        Pendientes — auto-cumple como «Con novedad» (cuenta como cumplida en
        el % OT), aunque no tenga novedad de Siscore ni justificación."""
        fila = self._calcular(_fila_ot(
            estado="ANULADA", fecha_emision="2026-01-05", fecha_entrega=None,
        ))
        self.assertTrue(fila["cumple_novedad"])
        self.assertEqual(fila["ot"], 1)
        self.assertFalse(fila["ot_pendiente"])  # antes: True (vencida por defecto)
        bucket = indicadores_cliente._serie_ot([fila], 7)[0]
        self.assertEqual(bucket["conNovedad"], 1)
        self.assertEqual(bucket["pendientes"], 0)
        self.assertEqual(bucket["pendientesVencidas"], 0)
        self.assertEqual(bucket["evaluables"], 1)  # entra al % como cumplida
        self.assertTrue(fila["anulada"])  # marca para chips/Excel del frontend

    def test_anulada_detectada_por_ws_though_informe_dice_transito(self):
        """(2026-11-10, caso 801232571) El informe del TMS NUNCA trae
        'ANULADA' — la guía queda en su último estado ('Transito Nacional')
        sin entrega. Si el WS de Siscore la detectó (guias_anuladas), el OT la
        trata igual: «Con novedad» que auto-cumple, NO pendiente vencida."""
        fila = self._calcular(
            _fila_ot(estado="Transito Nacional", fecha_emision="2026-01-05", fecha_entrega=None),
            anuladas={"999123": "2026-11-10T00:00:00"},
        )
        self.assertTrue(fila["anulada"])
        self.assertTrue(fila["cumple_novedad"])
        self.assertEqual(fila["ot"], 1)
        self.assertFalse(fila["ot_pendiente"])  # antes: vencida
        bucket = indicadores_cliente._serie_ot([fila], 7)[0]
        self.assertEqual(bucket["conNovedad"], 1)
        self.assertEqual(bucket["pendientesVencidas"], 0)

    def test_devolucion_total_auto_cumple_como_novedad(self):
        """(2026-11-11, caso 801216689) La novedad del informe TMS dice
        'DEVOLUCION TOTAL' (la carga volvió completa al remitente) y la guía
        queda sin entrega: NO va a Pendientes vencidas — auto-cumple.
        (2026-12-18) Ahora con ESTADO PROPIO «Devolución total» (antes iba
        dentro de «Con novedad»), mismo tratamiento en el %."""
        fila = self._calcular(_fila_ot(
            estado="CON NOVEDAD", novedad_tms="DEVOLUCION TOTAL",
            fecha_emision="2026-06-17", fecha_entrega=None,
        ))
        self.assertTrue(fila["devolucion_total"])
        self.assertTrue(fila["cumple_novedad"])
        self.assertEqual(fila["ot"], 1)
        self.assertFalse(fila["ot_pendiente"])  # antes: vencida
        bucket = indicadores_cliente._serie_ot([fila], 7)[0]
        self.assertEqual(bucket["devolucionTotal"], 1)  # estado propio
        self.assertEqual(bucket["conNovedad"], 0)
        self.assertEqual(bucket["pendientes"], 0)
        self.assertEqual(bucket["pendientesVencidas"], 0)
        self.assertEqual(bucket["evaluables"], 1)  # sigue cumpliendo en el %

    def test_devolucion_total_variante_larga_tambien_cumple(self):
        """La subcadena cubre variantes reales del TMS tipo 'SE HACE LA
        DEVOLUCION TOTAL POR MOTIVO DE ORDEN VE'."""
        fila = self._calcular(_fila_ot(
            estado="CON NOVEDAD",
            novedad_tms="SE HACE LA DEVOLUCION TOTAL POR MOTIVO DE ORDEN VE",
            fecha_emision="2026-06-17", fecha_entrega=None,
        ))
        self.assertTrue(fila["devolucion_total"])
        self.assertEqual(fila["ot"], 1)

    def test_devolucion_digitalizada_NO_auto_cumple(self):
        """'DEVOLUCION DIGITALIZADA' es la devolución ya surtida (con entrega):
        no es una devolución total en curso y NO dispara el auto-cumple."""
        fila = self._calcular(_fila_ot(
            estado="CON NOVEDAD", novedad_tms="DEVOLUCION DIGITALIZADA",
            fecha_emision=date.today().isoformat(), fecha_entrega=None,
        ))
        self.assertFalse(fila["devolucion_total"])
        # estado CON NOVEDAD sin reporte → sin promesa evaluable → pendiente
        # en curso (comportamiento de siempre, no cambia).
        self.assertTrue(fila["ot_pendiente"])

    def test_reprogramado_ENTREGADA_cumple_con_novedad(self):
        """(2026-11-11, caso 801221448, regla FINAL del usuario) Novedad TMS
        'REPROGRAMADO' CON fecha de entrega → «Cumple con novedad» (el caso
        cerró); SIN entrega → «Pendientes». Antes la entregada caía a
        «No aplica» por CON NOVEDAD sin reporte de Siscore."""
        fila = self._calcular(_fila_ot(
            estado="CON NOVEDAD", novedad_tms="REPROGRAMADO",
            fecha_emision="2026-07-30", fecha_entrega="2026-08-05",
        ))
        self.assertTrue(fila["cumple_novedad"])
        self.assertEqual(fila["ot"], 1)
        self.assertFalse(fila["ot_pendiente"])
        bucket = indicadores_cliente._serie_ot([fila], 7)[0]
        self.assertEqual(bucket["conNovedad"], 1)
        self.assertEqual(bucket["evaluables"], 1)

    def test_reprogramado_en_curso_es_pendiente(self):
        """REPROGRAMADO sin entrega → «Pendientes» (el caso no ha cerrado)."""
        fila = self._calcular(_fila_ot(
            estado="CON NOVEDAD", novedad_tms="REPROGRAMADO",
            fecha_emision=date.today().isoformat(), fecha_entrega=None,
        ))
        self.assertTrue(fila["ot_pendiente"])
        self.assertFalse(fila["cumple_novedad"])
        self.assertIsNone(fila["ot"])

    def test_rehusado_cumple_con_novedad(self):
        """(2026-11-11, regla final) REHUSADO CON entrega → auto-cumple como
        «Con novedad» (antes caía a «No aplica» por CON NOVEDAD sin reporte
        de Siscore)."""
        fila = self._calcular(_fila_ot(
            estado="CON NOVEDAD", novedad_tms="REHUSADO",
            fecha_emision="2026-07-30", fecha_entrega="2026-08-05",
        ))
        self.assertTrue(fila["cumple_novedad"])
        self.assertEqual(fila["ot"], 1)
        bucket = indicadores_cliente._serie_ot([fila], 7)[0]
        self.assertEqual(bucket["conNovedad"], 1)
        self.assertEqual(bucket["evaluables"], 1)

    def test_rehusado_EN_CURSO_es_pendiente(self):
        """(regla final) REHUSADO sin entrega → «Pendientes», NO cumple."""
        fila = self._calcular(_fila_ot(
            estado="CON NOVEDAD", novedad_tms="REHUSADO",
            fecha_emision=date.today().isoformat(), fecha_entrega=None,
        ))
        self.assertTrue(fila["ot_pendiente"])
        self.assertFalse(fila["cumple_novedad"])

    def test_cita_gana_antes_del_no_aplica(self):
        """(2026-11-11, fix 801226437) Guía CON cita cuyo destino NO está en
        tiempos_entrega (p. ej. 'DISFARMA CEDI BOGOTÁ'): antes el «sin
        promesa → No aplica» se evaluaba antes que la cita y la desperdiciaba.
        Ahora la cita decide el veredicto aunque no haya promesa de tarifa."""
        with patch.object(indicadores_cliente, "_mapa_citas_agendadas",
                          lambda: {"999123": "2026-11-10"}), \
             patch.object(indicadores_cliente, "_ciudad_y_dpto",
                          lambda f, usar_origen: ("SITIO QUE NO ESTA EN LA TABLA", "CUNDINAMARCA")):
            fila = _fila_ot(fecha_emision="2026-11-05", fecha_entrega="2026-11-10")
            indicadores_cliente._calcular_ot_filas([fila])
        self.assertEqual(fila["ot"], 1)  # entrega 10/11 == cita 10/11
        self.assertEqual(fila["origen_promesa"], "CITA")
        self.assertEqual(fila["fecha_promesa"], "2026-11-10")  # ES la cita
        # y una entrega TARDE con cita se juzga contra la cita, no No aplica
        with patch.object(indicadores_cliente, "_mapa_citas_agendadas",
                          lambda: {"999123": "2026-11-10"}), \
             patch.object(indicadores_cliente, "_ciudad_y_dpto",
                          lambda f, usar_origen: ("SITIO QUE NO ESTA EN LA TABLA", "CUNDINAMARCA")):
            fila2 = _fila_ot(fecha_emision="2026-11-05", fecha_entrega="2026-11-13")
            indicadores_cliente._calcular_ot_filas([fila2])
        self.assertEqual(fila2["ot"], 0)

    def test_sin_cita_y_sin_promesa_sigue_siendo_no_aplica(self):
        """Sin cita NI destino en la tabla → No aplica (comportamiento que el
        fix NO toca)."""
        with patch.object(indicadores_cliente, "_ciudad_y_dpto",
                          lambda f, usar_origen: ("SITIO QUE NO ESTA EN LA TABLA", "CUNDINAMARCA")):
            fila = _fila_ot(fecha_emision="2026-11-05", fecha_entrega="2026-11-10")
            indicadores_cliente._calcular_ot_filas([fila])
        self.assertIsNone(fila["ot"])
        self.assertFalse(fila["ot_pendiente"])


class FranjaCitaOTTests(unittest.TestCase):
    """(2026-12-18) OT por FRANJA HORARIA de la cita manual de /CitasEntrega:
    cuando la guía trae `hora_llegada` (columna « Hora  Llegada » del Bot 001)
    y se entregó el MISMO día de la cita, el veredicto se afina contra el fin
    de la franja (con gabela de 3h si inicio == fin). Fuera de la franja →
    nuevo segmento «No cumplieron cita» (incumplimiento evaluable)."""

    def _calcular(self, fila: dict, manuales: dict | None = None) -> dict:
        with patch.object(indicadores_cliente, "_mapa_citas_agendadas", lambda: {}), \
             patch.object(indicadores_cliente, "_mapa_citas_entrega", lambda: manuales or {}), \
             patch.object(indicadores_cliente, "_mapa_novedades_siscore", lambda: {}), \
             patch.object(indicadores_cliente, "_mapa_guias_anuladas", lambda: {}), \
             patch.object(indicadores_cliente, "_mapa_tiempos_carga",
                          lambda: {"par": {}, "mun": {"BOGOTA DC": 1}}), \
             patch.object(indicadores_cliente, "_mapa_tiempos_st", lambda: {"par": {}, "mun": {}}), \
             patch.object(indicadores_cliente, "_ciudad_y_dpto",
                          lambda f, usar_origen: ("BOGOTA DC", "CUNDINAMARCA")):
            indicadores_cliente._calcular_ot_filas([fila])
        return fila

    @staticmethod
    def _cita(fecha: str, hi: str = "08:00", hf: str = "12:00") -> dict:
        return {"999123": {"fecha": fecha, "hora_inicio": hi, "hora_fin": hf}}

    def test_entrega_dentro_de_la_franja_cumple(self):
        fila = self._calcular(
            _fila_ot(fecha_entrega="2026-11-10", hora_llegada="10:30"),
            manuales=self._cita("2026-11-10"),
        )
        self.assertEqual(fila["ot"], 1)
        self.assertFalse(fila["no_cumplio_cita"])
        self.assertEqual(fila["origen_promesa"], "CITA")
        self.assertEqual(fila["fecha_promesa"], "2026-11-10")  # ES la cita

    def test_entrega_tras_el_cierre_CUMPLE_por_dia_con_marca_informativa(self):
        """(2026-12-18, regla FINAL del área) El OT ajustado mide POR DÍA: la
        entrega del MISMO día de la cita CUMPLE aunque llegue después del
        cierre de la franja — la marca `no_cumplio_cita` queda informativa
        (chips/columnas/Excel) y NO baja el % ni crea segmento.
        (2026-12-21) hora_llegada viaja con el descuento de 1h ya aplicado
        (2026-12-22: era 2h): registro 15:00 → llegada 14:00, tras el
        cierre 12:00."""
        fila = self._calcular(
            _fila_ot(fecha_entrega="2026-11-10", hora_llegada="15:00"),
            manuales=self._cita("2026-11-10"),
        )
        self.assertEqual(fila["ot"], 1)  # cumple POR DÍA
        self.assertTrue(fila["no_cumplio_cita"])  # marca informativa
        self.assertEqual(fila["franja_cita"], "08:00–12:00")
        bucket = indicadores_cliente._serie_ot([fila], 7)[0]
        self.assertEqual(bucket["cumplieron"], 1)
        self.assertEqual(bucket["noCumplieronCita"], 0)  # el ajustado NO lo lleva
        self.assertEqual(bucket["evaluables"], 1)
        # …pero en el ÁCIDO la franja incumplida SÍ es segmento evaluable.
        bucket_acido = indicadores_cliente._serie_ot([fila], 7, acido=True)[0]
        self.assertEqual(bucket_acido["noCumplieronCita"], 1)
        self.assertEqual(bucket_acido["cumplieron"], 0)
        self.assertEqual(bucket_acido["evaluables"], 1)

    def test_entrega_antes_del_inicio_de_la_franja_cumple(self):
        """Regla del área: si fue ANTES, sí cumple (llegó temprano)."""
        fila = self._calcular(
            _fila_ot(fecha_entrega="2026-11-10", hora_llegada="06:30"),
            manuales=self._cita("2026-11-10"),
        )
        self.assertEqual(fila["ot"], 1)
        self.assertFalse(fila["no_cumplio_cita"])

    def test_gabela_tres_horas_cuando_inicio_igual_fin(self):
        """Franja 07:00 a 07:00 (sin sentido operativo) → efectiva 07:00 a
        10:00 (gabela): entrega 09:30 ni siquiera se marca; 13:00 CUMPLE por
        día pero lleva la marca informativa. La franja viaja en la fila YA con
        la gabela aplicada. (2026-12-22) horas ya descontadas 1h: registro
        10:30 → llegada 09:30; registro 15:00 → llegada 14:00."""
        fila_ok = self._calcular(
            _fila_ot(fecha_entrega="2026-11-10", hora_llegada="10:30"),
            manuales=self._cita("2026-11-10", "07:00", "07:00"),
        )
        self.assertEqual(fila_ok["ot"], 1)
        self.assertFalse(fila_ok["no_cumplio_cita"])  # dentro de la efectiva
        self.assertEqual(fila_ok["franja_cita"], "07:00–10:00")
        fila_tarde = self._calcular(
            _fila_ot(fecha_entrega="2026-11-10", hora_llegada="15:00"),
            manuales=self._cita("2026-11-10", "07:00", "07:00"),
        )
        self.assertEqual(fila_tarde["ot"], 1)  # regla final: por día
        self.assertTrue(fila_tarde["no_cumplio_cita"])  # informativo
        self.assertEqual(fila_tarde["franja_cita"], "07:00–10:00")

    def test_sin_hora_llegada_compara_solo_la_fecha(self):
        """Histórico previo al Bot 001 (sin hora_llegada): mismo día de cita →
        cumple, como siempre. Regresión del arranque de la columna."""
        fila = self._calcular(
            _fila_ot(fecha_entrega="2026-11-10"),
            manuales=self._cita("2026-11-10"),
        )
        self.assertEqual(fila["ot"], 1)
        self.assertFalse(fila["no_cumplio_cita"])

    def test_hora_llegada_basura_compara_solo_la_fecha(self):
        fila = self._calcular(
            _fila_ot(fecha_entrega="2026-11-10", hora_llegada="BOGOTA"),
            manuales=self._cita("2026-11-10"),
        )
        self.assertEqual(fila["ot"], 1)
        self.assertFalse(fila["no_cumplio_cita"])

    def test_hora_llegada_descuenta_una_hora(self):
        """(2026-12-21) La «Hora Llegada» del TMS es el registro del conductor
        al TERMINAR la entrega: la fila viaja con llegada = registro − 1h en
        TODA salida (tablas, chips, Excel, Trazabilidad) y el juicio de franja
        usa la hora AJUSTADA. (2026-12-22: eran − 2h; el área lo bajó a 1.)"""
        # registro 14:20 → llegada 13:20, tras el cierre 12:00 → marca
        fila = self._calcular(
            _fila_ot(fecha_entrega="2026-11-10", hora_llegada="14:20"),
            manuales=self._cita("2026-11-10"),
        )
        self.assertEqual(fila["hora_llegada"], "13:20")
        self.assertTrue(fila["no_cumplio_cita"])
        # registro 12:30 → llegada 11:30, DENTRO de la franja → sin marca
        fila_temprano = self._calcular(
            _fila_ot(fecha_entrega="2026-11-10", hora_llegada="12:30"),
            manuales=self._cita("2026-11-10"),
        )
        self.assertEqual(fila_temprano["hora_llegada"], "11:30")
        self.assertFalse(fila_temprano["no_cumplio_cita"])
        # registro anterior a las 01:00 → tope 00:00 (día previo no afirmable)
        self.assertEqual(indicadores_cliente._ajustar_hora_llegada("00:30"), "00:00")
        # basura → None (la fila conserva el crudo, solo informativo)
        self.assertIsNone(indicadores_cliente._ajustar_hora_llegada("BOGOTA"))

    def test_entrega_dia_siguiente_es_no_cumplieron_clasico(self):
        """El día posterior a la cita es «No cumplieron» normal (por día)."""
        fila = self._calcular(
            _fila_ot(fecha_entrega="2026-11-11", hora_llegada="09:00"),
            manuales=self._cita("2026-11-10"),
        )
        self.assertEqual(fila["ot"], 0)
        self.assertFalse(fila["no_cumplio_cita"])
        bucket = indicadores_cliente._serie_ot([fila], 7)[0]
        self.assertEqual(bucket["noCumplieron"], 1)

    def test_entrega_antes_del_dia_de_la_cita_cumple(self):
        fila = self._calcular(
            _fila_ot(fecha_entrega="2026-11-08", hora_llegada="18:00"),
            manuales=self._cita("2026-11-10"),
        )
        self.assertEqual(fila["ot"], 1)
        self.assertFalse(fila["no_cumplio_cita"])

    def test_cita_agendada_sin_franja_no_se_afina_por_hora(self):
        """La franja SOLO participa en las citas MANUALES de /CitasEntrega
        (citas_agendadas no tiene franja) — aunque haya hora_llegada."""
        with patch.object(indicadores_cliente, "_mapa_citas_agendadas",
                          lambda: {"999123": "2026-11-10"}):
            fila = _fila_ot(fecha_entrega="2026-11-10", hora_llegada="23:00")
            indicadores_cliente._calcular_ot_filas([fila])
        self.assertEqual(fila["ot"], 1)  # mismo día → cumple (fecha plana)
        self.assertFalse(fila["no_cumplio_cita"])

    def test_serie_evaluables_sin_franja(self):
        """(regla final) La franja NO participa en la serie: la fuera de
        franja con ot=1 (cumple por día) va a Cumplieron."""
        filas = [
            {"fecha_emision": "2026-11-03", "ot": 1},
            {"fecha_emision": "2026-11-04", "ot": 0},
            {"fecha_emision": "2026-11-05", "ot": 1, "no_cumplio_cita": True},
        ]
        bucket = indicadores_cliente._serie_ot(filas, 7)[0]
        self.assertEqual(bucket["cumplieron"], 2)
        self.assertEqual(bucket["noCumplieron"], 1)
        self.assertEqual(bucket["noCumplieronCita"], 0)  # ajustado sin franja
        self.assertEqual(bucket["evaluables"], 3)

    def test_ot_por_campo_sin_franja_en_ajustado_con_franja_en_acido(self):
        filas = [
            {"ciudad_destino": "BOGOTA DC", "ot": 1},
            {"ciudad_destino": "BOGOTA DC", "ot": 1, "no_cumplio_cita": True},
            {"ciudad_destino": "BOGOTA DC", "ot": 0},
        ]
        grupos = indicadores_cliente._ot_por_campo(filas, "ciudad_destino")
        self.assertEqual(grupos[0]["cumplieron"], 2)  # la fuera de franja cumple
        self.assertEqual(grupos[0]["no_cumplieron"], 1)
        self.assertEqual(grupos[0]["no_cumplieron_cita"], 0)
        # ácido: la fuera de franja es incumplimiento propio
        grupos_acidos = indicadores_cliente._ot_por_campo(filas, "ciudad_destino", acido=True)
        self.assertEqual(grupos_acidos[0]["no_cumplieron_cita"], 1)

    def test_ot_acido_juzga_contra_tarifa_ignorando_la_cita(self):
        """(2026-12-18) OT ÁCIDO: la cita de entrega NO participa — se juzga
        contra la promesa de TARIFA. Guía con cita del 10/11 (cumple AJUSTADO)
        pero tarifa ~02/11 y entrega 10/11 → ácido ot=0."""
        fila = self._calcular(
            _fila_ot(fecha_entrega="2026-11-10"),  # emitida 01/11, Bogotá=1 hábil → tarifa 02/11
            manuales=self._cita("2026-11-10"),
        )
        self.assertEqual(fila["ot"], 1)  # ajustado: la cita manda
        self.assertEqual(fila["origen_promesa"], "CITA")
        self.assertEqual(fila["ot_acido"], 0)  # ácido: entrega > tarifa
        self.assertEqual(fila["fecha_promesa_tarifa"], "2026-11-03")  # 01-nov es domingo → 1 hábil = 03
        serie_acida = indicadores_cliente._serie_ot([fila], 7, acido=True)[0]
        self.assertEqual(serie_acida["noCumplieron"], 1)
        self.assertEqual(serie_acida["cumplieron"], 0)
        # la serie oficial no cambia
        serie_oficial = indicadores_cliente._serie_ot([fila], 7)[0]
        self.assertEqual(serie_oficial["cumplieron"], 1)

    def test_ot_acido_fuera_de_franja_puede_cumplir_por_tarifa(self):
        """(regla final) Fuera de franja: el ajustado CUMPLE por día (con
        marca informativa) y el ácido se juzga por tarifa (aquí mismo día de
        la tarifa → también cumple)."""
        fila = self._calcular(
            _fila_ot(fecha_entrega="2026-11-02", hora_llegada="18:00"),
            manuales=self._cita("2026-11-02"),
        )
        # ajustado: misma fecha de cita → cumple POR DÍA, marca informativa
        self.assertEqual(fila["ot"], 1)
        self.assertTrue(fila["no_cumplio_cita"])
        # ácido: tarifa 02/11, entregada 02/11 → cumple
        self.assertEqual(fila["ot_acido"], 1)


class FranjaHelpersTests(unittest.TestCase):
    """_minutos_hora / _franja_efectiva — parseo defensivo y gabela."""

    def test_minutos_hora(self):
        ic = indicadores_cliente
        self.assertEqual(ic._minutos_hora("07:30"), 450)
        self.assertEqual(ic._minutos_hora("7:30:00"), 450)
        self.assertEqual(ic._minutos_hora("23:59"), 1439)
        self.assertIsNone(ic._minutos_hora("25:00"))
        self.assertIsNone(ic._minutos_hora("07:70"))
        self.assertIsNone(ic._minutos_hora("BOGOTA"))
        self.assertIsNone(ic._minutos_hora(None))
        self.assertIsNone(ic._minutos_hora(""))

    def test_franja_efectiva(self):
        ic = indicadores_cliente
        self.assertEqual(ic._franja_efectiva("08:00", "12:00"), 720)
        # gabela: inicio == fin → +3h
        self.assertEqual(ic._franja_efectiva("07:00", "07:00"), 600)
        # invertida también recibe la gabela (fin <= inicio)
        self.assertEqual(ic._franja_efectiva("12:00", "08:00"), 900)
        # tope 23:59 para franjas nocturnas
        self.assertEqual(ic._franja_efectiva("22:00", "22:00"), 1439)
        # franja no evaluable
        self.assertIsNone(ic._franja_efectiva("xx", "12:00"))
        self.assertIsNone(ic._franja_efectiva(None, None))


class CiudadYDptoTests(unittest.TestCase):
    """(2026-11-11, fix 801226889) _ciudad_y_dpto: ciudad_destino viene
    SIEMPRE 'CIUDAD - DEPARTAMENTO' — el split debe hacerse aunque el dpto ya
    esté cargado (si no, municipio quedaba 'BUCARAMANGA - SANTANDER' y el
    lookup de días de tiempos_entrega fallaba → «No aplica»)."""

    def _calcular_ciudad(self, fila):
        with patch.object(indicadores_cliente, "_mapa_correcciones", lambda: {}):
            return indicadores_cliente._ciudad_y_dpto(fila, usar_origen=False)

    def test_con_dpto_cargado_la_ciudad_se_parte(self):
        mun, dpto = self._calcular_ciudad({
            "ciudad_destino": "BUCARAMANGA - SANTANDER",
            "departamento_destino": "SANTANDER",
        })
        self.assertEqual(mun, "BUCARAMANGA")
        self.assertEqual(dpto, "SANTANDER")

    def test_sin_dpto_el_split_lo_aporta(self):
        mun, dpto = self._calcular_ciudad({"ciudad_destino": "BUCARAMANGA - SANTANDER"})
        self.assertEqual(mun, "BUCARAMANGA")
        self.assertEqual(dpto, "SANTANDER")

    def test_dpto_de_columna_gana_al_del_split(self):
        # columna explícita distinta al sufijo: se queda la de la columna
        mun, dpto = self._calcular_ciudad({
            "ciudad_destino": "BUCARAMANGA - SANTANDER",
            "departamento_destino": "NORTE DE SANTANDER",
        })
        self.assertEqual(mun, "BUCARAMANGA")
        self.assertEqual(dpto, "NORTE DE SANTANDER")


class SerieOTPendientesTests(unittest.TestCase):
    """Buckets del gráfico: pendientes/pendientesVencidas separadas y FUERA de
    evaluables. _serie_ot solo lee campos — no necesita mapas."""

    def test_buckets_y_evaluables(self):
        filas = [
            # En curso en plazo
            {"fecha_emision": "2026-11-01", "ot_pendiente": True, "ot_pendiente_vencida": False},
            # En curso vencida
            {"fecha_emision": "2026-11-02", "ot_pendiente": True, "ot_pendiente_vencida": True},
            # Entregadas: una cumple, una no
            {"fecha_emision": "2026-11-03", "ot": 1},
            {"fecha_emision": "2026-11-04", "ot": 0},
            # Sin promesa evaluable
            {"fecha_emision": "2026-11-05", "ot": None},
        ]
        bucket = indicadores_cliente._serie_ot(filas, 7)[0]
        self.assertEqual(bucket["pendientes"], 1)
        self.assertEqual(bucket["pendientesVencidas"], 1)
        self.assertEqual(bucket["cumplieron"], 1)
        self.assertEqual(bucket["noCumplieron"], 1)
        self.assertEqual(bucket["noAplica"], 1)
        # evaluables = cumplieron + noCumplieron + conNovedad — SIN pendientes
        self.assertEqual(bucket["evaluables"], 2)
        self.assertEqual(bucket["total"], 5)

    def test_fila_vieja_sin_campo_ot_pendiente_no_rompe(self):
        """Filas que no pasaron por el nuevo código (sin ot_pendiente) caen a
        su veredicto de siempre."""
        bucket = indicadores_cliente._serie_ot(
            [{"fecha_emision": "2026-11-01", "ot": 1}], 7
        )[0]
        self.assertEqual(bucket["cumplieron"], 1)
        self.assertEqual(bucket["pendientes"], 0)

    def test_ot_acido_sin_promesa_de_tarifa_es_no_aplica(self):
        """Guía con cita cuyo destino NO está en la tabla: el ajustado cumple
        por la cita; el ácido, sin tarifa, cae a No aplica."""
        with patch.object(indicadores_cliente, "_mapa_citas_agendadas", lambda: {}), \
             patch.object(indicadores_cliente, "_mapa_citas_entrega",
                          lambda: {"999123": {"fecha": "2026-11-10", "hora_inicio": "08:00", "hora_fin": "12:00"}}), \
             patch.object(indicadores_cliente, "_mapa_novedades_siscore", lambda: {}), \
             patch.object(indicadores_cliente, "_mapa_guias_anuladas", lambda: {}), \
             patch.object(indicadores_cliente, "_mapa_tiempos_carga", lambda: {"par": {}, "mun": {}}), \
             patch.object(indicadores_cliente, "_mapa_tiempos_st", lambda: {"par": {}, "mun": {}}), \
             patch.object(indicadores_cliente, "_ciudad_y_dpto",
                          lambda f, usar_origen: ("SITIO QUE NO ESTA EN LA TABLA", "CUNDINAMARCA")):
            fila = _fila_ot(fecha_emision="2026-11-05", fecha_entrega="2026-11-10")
            indicadores_cliente._calcular_ot_filas([fila])
        self.assertEqual(fila["ot"], 1)  # ajustado por cita
        self.assertIsNone(fila["ot_acido"])  # sin tarifa → No aplica
        serie_acida = indicadores_cliente._serie_ot([fila], 7, acido=True)[0]
        self.assertEqual(serie_acida["noAplica"], 1)

    def test_serie_por_fecha_de_promesa(self):
        """(2026-12-18) Serie gemela con campo='fecha_promesa': cada guía se
        bucketea por la fecha contra la que SE JUZGÓ; las sin promesa no
        aparecen (no tienen fecha que bucketear)."""
        filas = [
            {"fecha_emision": "2026-10-28", "fecha_promesa": "2026-11-02", "ot": 1},
            {"fecha_emision": "2026-10-30", "fecha_promesa": "2026-11-02", "ot": 0},
            # sin promesa evaluable (No aplica): solo existe en la serie por despacho
            {"fecha_emision": "2026-11-01", "fecha_promesa": None, "ot": None},
        ]
        por_promesa = indicadores_cliente._serie_ot(filas, 7, campo="fecha_promesa")
        self.assertEqual(len(por_promesa), 1)
        self.assertEqual(por_promesa[0]["periodo"], "2026-11")
        self.assertEqual(por_promesa[0]["cumplieron"], 1)
        self.assertEqual(por_promesa[0]["noCumplieron"], 1)
        self.assertEqual(por_promesa[0]["total"], 2)  # la sin promesa NO está
        # la serie por despacho (default) sigue igual que siempre: 2 buckets
        # (oct con las 2 primeras, nov con la sin promesa)
        por_despacho = indicadores_cliente._serie_ot(filas, 7)
        self.assertEqual(sum(b["total"] for b in por_despacho), 3)


class FilaPendienteHelperTests(unittest.TestCase):
    """(2026-11-10) Helper de /pendientes: límite = cita usada (manual o
    agendada) y si no hay, la promesa; días calendario desde HOY."""

    def test_dias_vs_cita_usada(self):
        hoy = date.today()
        fila = {"guia": "1", "fecha_cita_usada": (hoy - timedelta(days=3)).isoformat(),
                "fecha_promesa": "2000-01-01"}
        r = indicadores_cliente._fila_pendiente(fila, hoy)
        self.assertEqual(r["origen_limite"], "CITA")
        self.assertEqual(r["dias_vs_limite"], 3)

    def test_dias_vs_promesa_sin_cita(self):
        hoy = date.today()
        fila = {"guia": "2", "fecha_cita_usada": None,
                "fecha_promesa": (hoy + timedelta(days=2)).isoformat()}
        r = indicadores_cliente._fila_pendiente(fila, hoy)
        self.assertEqual(r["origen_limite"], "PROMESA")
        self.assertEqual(r["dias_vs_limite"], -2)  # aún en plazo

    def test_sin_limite_evaluable(self):
        r = indicadores_cliente._fila_pendiente({"guia": "3"}, date.today())
        self.assertIsNone(r["origen_limite"])
        self.assertIsNone(r["dias_vs_limite"])

    def test_orden_vencidas_mas_atrasada_primero(self):
        """El endpoint ordena vencidas desc (más atrasada arriba) y en curso
        asc (la que vence primero arriba); sin días evaluable al final."""
        vencidas = [
            {"dias_vs_limite": 2},
            {"dias_vs_limite": 40},
            {"dias_vs_limite": None},
            {"dias_vs_limite": 10},
        ]
        vencidas.sort(key=lambda r: -(r["dias_vs_limite"] if r["dias_vs_limite"] is not None else -10**6))
        self.assertEqual([r["dias_vs_limite"] for r in vencidas], [40, 10, 2, None])
        en_curso = [
            {"dias_vs_limite": -5},
            {"dias_vs_limite": None},
            {"dias_vs_limite": -1},
        ]
        en_curso.sort(key=lambda r: r["dias_vs_limite"] if r["dias_vs_limite"] is not None else 10**6)
        self.assertEqual([r["dias_vs_limite"] for r in en_curso], [-5, -1, None])


class OTPorCampoConteosTests(unittest.TestCase):
    """(2026-12-19) _ot_por_campo: conteos NO evaluables por grupo, grupos
    solo-pendientes con pct None y corte `top` por VOLUMEN (antes por pct —
    descartaba del payload a los destinatarios con incumplimientos)."""

    def test_conteos_no_evaluables_y_grupo_solo_pendientes(self):
        filas = [
            {"destinatario": "A", "ot": 1},
            {"destinatario": "A", "ot_pendiente": True, "ot_pendiente_vencida": True},
            {"destinatario": "B", "ot_pendiente": True, "ot_pendiente_vencida": False},
            {"destinatario": "C", "ot": None},  # sin promesa evaluable
        ]
        grupos = {g["clave"]: g for g in indicadores_cliente._ot_por_campo(filas, "destinatario")}
        self.assertEqual(grupos["A"]["pendientes_vencidas"], 1)
        self.assertEqual(grupos["A"]["pendientes"], 0)
        self.assertEqual(grupos["A"]["evaluables"], 1)
        # B SOLO pendiente: viaja (antes se descartaba por evaluables 0) con
        # pct None — la leyenda-filtro «Pendientes» tiene qué mostrar.
        self.assertEqual(grupos["B"]["pendientes"], 1)
        self.assertEqual(grupos["B"]["evaluables"], 0)
        self.assertIsNone(grupos["B"]["pct"])
        self.assertEqual(grupos["C"]["no_aplica"], 1)
        self.assertIsNone(grupos["C"]["pct"])
        # los grupos sin evaluables quedan AL FINAL del orden de salida
        claves = [g["clave"] for g in indicadores_cliente._ot_por_campo(filas, "destinatario")]
        self.assertEqual(claves[0], "A")
        self.assertEqual(set(claves[1:]), {"B", "C"})

    def test_top_corta_por_volumen_no_por_cumplimiento(self):
        """El recorte top=100 debe conservar a los destinatarios con MUCHO
        volumen aunque incumplan — antes el orden por pct los eliminaba y la
        leyenda «No cumplieron (cita)» vaciaba el gráfico."""
        filas = [
            # GRANDE: 10 guías, 1 incumplida (90%)
            *[{"destinatario": "GRANDE", "ot": 1} for _ in range(9)],
            {"destinatario": "GRANDE", "ot": 0},
        ]
        # 120 destinatarios chicos al 100% (antes ocupaban TODO el top-100)
        for i in range(120):
            filas.append({"destinatario": f"CHICO {i:03d}", "ot": 1})
        recortados = indicadores_cliente._ot_por_campo(filas, "destinatario", top=100)
        claves = {g["clave"] for g in recortados}
        self.assertIn("GRANDE", claves)
        # los 120 chicos empatan en volumen (1 guía) → desempate por clave:
        # CHICO 000..099 llenan el resto del corte
        self.assertIn("CHICO 000", claves)
        self.assertNotIn("CHICO 119", claves)
        # el orden de SALIDA sigue siendo del más cumplido al menos (los 100%
        # arriba, GRANDE con 90% al final)
        self.assertEqual(recortados[-1]["clave"], "GRANDE")
        self.assertEqual(recortados[0]["pct"], 100.0)

    def test_pendiente_se_clasifica_antes_que_la_franja(self):
        """Misma prioridad que _serie_ot: una guía EN CURSO con marca de franja
        (no debería coexistir, pero defensivo) cuenta como pendiente, no ncc."""
        filas = [
            {"destinatario": "A", "ot_pendiente": True, "no_cumplio_cita": True},
        ]
        grupos = indicadores_cliente._ot_por_campo(filas, "destinatario", acido=True)
        self.assertEqual(grupos[0]["pendientes"], 1)
        self.assertEqual(grupos[0]["no_cumplieron_cita"], 0)


class FechaEntregaUsadaTests(unittest.TestCase):
    """(2026-12-21) _calcular_ot_filas persiste la entrega YA PARSEADA en
    `fecha_entrega_usada` (la cruda del TMS no se puede comparar por día
    contra el ISO de la cita) — la usa el cumplimiento de citas."""

    def _calcular(self, fila: dict) -> dict:
        with patch.object(indicadores_cliente, "_mapa_citas_agendadas", lambda: {}), \
             patch.object(indicadores_cliente, "_mapa_citas_entrega", lambda: {}), \
             patch.object(indicadores_cliente, "_mapa_novedades_siscore", lambda: {}), \
             patch.object(indicadores_cliente, "_mapa_guias_anuladas", lambda: {}), \
             patch.object(indicadores_cliente, "_mapa_tiempos_carga",
                          lambda: {"par": {}, "mun": {"BOGOTA DC": 1}}), \
             patch.object(indicadores_cliente, "_mapa_tiempos_st", lambda: {"par": {}, "mun": {}}), \
             patch.object(indicadores_cliente, "_ciudad_y_dpto",
                          lambda f, usar_origen: ("BOGOTA DC", "CUNDINAMARCA")):
            indicadores_cliente._calcular_ot_filas([fila])
        return fila

    def test_iso_cuando_hay_entrega(self):
        fila = self._calcular(_fila_ot(fecha_entrega="2026-11-10"))
        self.assertEqual(fila["fecha_entrega_usada"], "2026-11-10")

    def test_none_sin_entrega(self):
        fila = self._calcular(_fila_ot(fecha_entrega=None))
        self.assertIsNone(fila["fecha_entrega_usada"])

    def test_none_fecha_basura(self):
        fila = self._calcular(_fila_ot(fecha_entrega="0000-00-00"))
        self.assertIsNone(fila["fecha_entrega_usada"])


def _fila_cita_entregada(**extra) -> dict:
    """Fila sintética de ENTREGADA con cita el 2026-12-10 (mismo día,
    dentro de franja por defecto) para _resumen_citas/_fila_cita."""
    fila = {
        "guia": "999321",
        "estado": "ENTREGADO",
        "fecha_cita_usada": "2026-12-10",
        "fecha_entrega_usada": "2026-12-10",
        "franja_cita": "08:00–12:00",
        "hora_llegada": "10:30",
        "no_cumplio_cita": False,
    }
    fila.update(extra)
    return fila


class ResumenCitasTests(unittest.TestCase):
    """(2026-12-21) % de cumplimiento de citas del resumen de /guias: universo
    = ENTREGADAS con cita y entrega evaluable; veredicto con franja."""

    def test_entrega_antes_de_la_cita_cumple(self):
        r = indicadores_cliente._resumen_citas(
            [_fila_cita_entregada(fecha_entrega_usada="2026-12-08")])
        self.assertEqual(r["citas_total"], 1)
        self.assertEqual(r["citas_cumplen"], 1)
        self.assertEqual(r["citas_pct"], 100.0)

    def test_mismo_dia_fuera_de_franja_no_cumple(self):
        r = indicadores_cliente._resumen_citas(
            [_fila_cita_entregada(no_cumplio_cita=True, hora_llegada="15:00")])
        self.assertEqual(r["citas_cumplen"], 0)
        self.assertEqual(r["citas_no_cumplen_franja"], 1)
        self.assertEqual(r["citas_pct"], 0.0)

    def test_entrega_despues_del_dia_no_cumple(self):
        r = indicadores_cliente._resumen_citas(
            [_fila_cita_entregada(fecha_entrega_usada="2026-12-12")])
        self.assertEqual(r["citas_no_cumplen_dia"], 1)
        self.assertEqual(r["citas_pct"], 0.0)

    def test_sin_franja_u_hora_cumple_juzgada_por_dia(self):
        r = indicadores_cliente._resumen_citas(
            [_fila_cita_entregada(franja_cita=None, hora_llegada=None)])
        self.assertEqual(r["citas_cumplen"], 1)

    def test_pct_mezclado(self):
        filas = [
            _fila_cita_entregada(guia="1"),  # cumple
            _fila_cita_entregada(guia="2", fecha_entrega_usada="2026-12-12"),  # no_dia
            _fila_cita_entregada(guia="3", no_cumplio_cita=True),  # no_franja
            _fila_cita_entregada(guia="4", fecha_entrega_usada="2026-12-09"),  # cumple (antes)
        ]
        r = indicadores_cliente._resumen_citas(filas)
        self.assertEqual(r["citas_total"], 4)
        self.assertEqual(r["citas_cumplen"], 2)
        self.assertEqual(r["citas_no_cumplen_dia"], 1)
        self.assertEqual(r["citas_no_cumplen_franja"], 1)
        self.assertEqual(r["citas_pct"], 50.0)

    # (2026-12-30) Novedad justificada (o TMS que auto-cumple): AMPARA la cita
    # — cuenta como cumplida aunque entregó fuera del día/franja.
    def test_justificada_entregada_tarde_cuenta_como_cumple(self):
        r = indicadores_cliente._resumen_citas(
            [_fila_cita_entregada(fecha_entrega_usada="2026-12-12", novedad="reagenda cita")])
        self.assertEqual(r["citas_total"], 1)
        self.assertEqual(r["citas_cumplen"], 1)
        self.assertEqual(r["citas_amparadas"], 1)
        self.assertEqual(r["citas_no_cumplen_dia"], 0)  # el crudo no suma a incumplimientos
        self.assertEqual(r["citas_pct"], 100.0)

    def test_justificada_fuera_de_franja_cuenta_como_cumple(self):
        r = indicadores_cliente._resumen_citas(
            [_fila_cita_entregada(no_cumplio_cita=True, cumple_novedad=True)])
        self.assertEqual(r["citas_cumplen"], 1)
        self.assertEqual(r["citas_amparadas"], 1)
        self.assertEqual(r["citas_no_cumplen_franja"], 0)
        self.assertEqual(r["citas_pct"], 100.0)

    def test_justificada_que_cumple_no_doble_cuenta(self):
        # Cumplió el día y la franja Y tiene novedad → 1 cumplida, 1 amparada
        # (amparadas es un SUBCONJUNTO informativo de cumplen, no se suma).
        r = indicadores_cliente._resumen_citas(
            [_fila_cita_entregada(cumple_novedad=True)])
        self.assertEqual(r["citas_total"], 1)
        self.assertEqual(r["citas_cumplen"], 1)
        self.assertEqual(r["citas_amparadas"], 1)

    def test_fuera_del_universo(self):
        r = indicadores_cliente._resumen_citas([
            _fila_cita_entregada(guia="1"),
            _fila_cita_entregada(guia="2", fecha_cita_usada=None),  # sin cita
            _fila_cita_entregada(guia="3", estado="PENDIENTE"),  # no entregada
            _fila_cita_entregada(guia="4", fecha_entrega_usada=None),  # entrega no evaluable
        ])
        self.assertEqual(r["citas_total"], 1)

    def test_total_cero_pct_none(self):
        self.assertIsNone(indicadores_cliente._resumen_citas([])["citas_pct"])


class FilaCitaHelperTests(unittest.TestCase):
    """(2026-12-21) Fila de la sección `citas` de /pendientes: hereda la base
    de _fila_pendiente y añade franja/hora/veredicto/días vs cita."""

    def test_no_dia_con_dias_vs_cita(self):
        fila = _fila_cita_entregada(fecha_entrega_usada="2026-12-12",
                                    destinatario="CLINICA X", ciudad_destino="BOGOTA DC")
        r = indicadores_cliente._fila_cita(fila, date(2026, 12, 21))
        self.assertEqual(r["veredicto_cita"], "no_dia")
        self.assertEqual(r["dias_vs_cita"], 2)
        self.assertEqual(r["destinatario"], "CLINICA X")  # hereda la base
        self.assertFalse(r["degradada"])

    def test_no_franja(self):
        fila = _fila_cita_entregada(no_cumplio_cita=True)
        r = indicadores_cliente._fila_cita(fila, date(2026, 12, 21))
        self.assertEqual(r["veredicto_cita"], "no_franja")
        self.assertEqual(r["dias_vs_cita"], 0)
        self.assertFalse(r["degradada"])

    def test_cumple_degradada_sin_franja_u_hora(self):
        fila = _fila_cita_entregada(franja_cita=None, hora_llegada=None)
        r = indicadores_cliente._fila_cita(fila, date(2026, 12, 21))
        self.assertEqual(r["veredicto_cita"], "cumplio")
        self.assertTrue(r["degradada"])

    def test_cumple_con_franja_no_degradada(self):
        r = indicadores_cliente._fila_cita(_fila_cita_entregada(), date(2026, 12, 21))
        self.assertEqual(r["veredicto_cita"], "cumplio")
        self.assertFalse(r["degradada"])
        self.assertEqual(r["franja_cita"], "08:00–12:00")
        self.assertEqual(r["hora_llegada"], "10:30")

    # (2026-12-30) La fila lleva la marca de amparo: el veredicto crudo viaja
    # igual (día/franja) pero el chip y el % la cuentan como cumplida.
    def test_amparada_marca_y_veredicto_crudo(self):
        r = indicadores_cliente._fila_cita(
            _fila_cita_entregada(fecha_entrega_usada="2026-12-12", novedad="siniestro"),
            date(2026, 12, 21))
        self.assertEqual(r["veredicto_cita"], "no_dia")  # el crudo no se maquilla
        self.assertTrue(r["amparada_novedad"])

    def test_sin_novedad_no_amparada(self):
        r = indicadores_cliente._fila_cita(_fila_cita_entregada(), date(2026, 12, 21))
        self.assertFalse(r["amparada_novedad"])


if __name__ == "__main__":
    unittest.main()
