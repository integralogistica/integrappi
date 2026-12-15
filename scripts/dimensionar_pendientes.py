"""Dimensionar las guías pendientes del portal Kabi (fresenius-kabi): cuántas
hay, qué tan viejas son y cuántas ya se sabe que están anuladas
(`guias_anuladas`) — para decidir si conviene un sondeo masivo contra el WS de
Siscore en vivo (la anulación solo la sabe el WS; el informe del TMS nunca la
trae).

Corre con las MISMAS funciones del endpoint /pendientes (misma
`_calcular_ot_filas`, mismas tablas de Mongo) sobre las bases de producción
(lectura). NO escribe nada.

Uso: python scripts/dimensionar_pendientes.py
"""
import sys
from collections import Counter
from datetime import datetime
from pathlib import Path

BASE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BASE))

from rutas import indicadores_cliente as ic  # noqa: E402

CLIENTE_ID = "fresenius-kabi"


def main() -> None:
    cliente = ic.CLIENTES[CLIENTE_ID]
    print(f"Cliente: {cliente['nombre']} ({CLIENTE_ID})")

    # Misma pasada del endpoint: SQL de TODAS las guías del cliente + OT.
    nombres = ic._nombres_por_grupo(cliente, None)
    minimas = ic.guias_minimas_cliente(nombres, [], [])
    print(f"Guías totales del cliente en el TMS: {len(minimas)}")

    for f in minimas:
        f["estado"], f["estado_crudo"] = ic._normalizar_estado(f.get("estado"))
    ic._calcular_ot_filas(minimas)
    ic._adjuntar_novedades(minimas)

    hoy = ic._hoy_colombia()
    anuladas_map = ic._mapa_guias_anuladas()
    print(f"Guías en guias_anuladas (detectadas por consultas en Trazabilidad): {len(anuladas_map)}")

    # Segmentación igual a /pendientes (las cards clicables del portal).
    vencidas, en_curso, no_aplica = [], [], []
    n_con_novedad = n_anuladas = n_dev_total = 0
    for f in minimas:
        if f.get("anulada"):
            n_anuladas += 1
            continue
        if f.get("devolucion_total"):
            n_dev_total += 1
            continue
        if f.get("novedad") or f.get("cumple_novedad"):
            n_con_novedad += 1
            continue
        if f.get("ot_pendiente"):
            (vencidas if f.get("ot_pendiente_vencida") else en_curso).append(f)
        elif f.get("ot") is None:
            no_aplica.append(f)

    total_en_curso = len(en_curso) + len(vencidas) + len(no_aplica)
    print()
    print("=== Segmentos de guías EN CURSO (sin entrega) — TODO el histórico ===")
    print(f"  Pendientes vencidas: {len(vencidas)}")
    print(f"  Pendientes en plazo: {len(en_curso)}")
    print(f"  No aplica (sin cita ni promesa): {len(no_aplica)}")
    print(f"  TOTAL en curso (las 3 cards del portal): {total_en_curso}")
    print(f"  (referencia) Con novedad auto-cumplen: {n_con_novedad}; "
          f"anuladas ya rescatadas: {n_anuladas}; devolución total: {n_dev_total}")

    universo = en_curso + vencidas
    print()
    print("=== Universo a sondear contra el WS (pendientes + vencidas) ===")
    if not universo:
        print("  (vacío)")
        return

    # Qué dice el TMS de esas guías (el informe NUNCA dice ANULADA).
    estados = Counter((f.get("estado_crudo") or "(vacío)") for f in universo)
    print("  Estado crudo del TMS:")
    for est, n in estados.most_common():
        print(f"    {n:>5}  {est}")

    # Edad: por mes de emisión y por días vencidas.
    meses = Counter((f.get("fecha_emision") or "?")[:7] for f in universo)
    print("  Por mes de EMISIÓN:")
    for m, n in sorted(meses.items(), reverse=True):
        print(f"    {n:>5}  {m}")

    # Días vs límite (vencidas positivas; en curso negativas = margen).
    def dias(f):
        fila = ic._fila_pendiente(f, hoy)
        return fila["dias_vs_limite"]

    dias_curso = [dias(f) for f in en_curso]
    dias_venc = [dias(f) for f in vencidas]
    for corte in (7, 30, 60, 90):
        n = sum(1 for d in dias_venc if d is not None and d > corte)
        print(f"  Vencidas con más de {corte} días de atraso: {n}")

    # Vecinas ya anuladas que sí fueron consultadas (para estimar la tasa).
    # Guías del universo que YA están en guias_anuladas no deberían existir
    # (el OT las saca de pendientes), pero verificamos por si el cache/estado
    # diverge.
    ya_anuladas = [f.get("guia") for f in universo if str(f.get("guia") or "").strip().upper() in anuladas_map]
    print(f"  Del universo, ya en guias_anuladas (NO deberían): {len(ya_anuladas)} {ya_anuladas[:10]}")

    # Estimación del sondeo masivo (timeout 90 s, ~40-90 s por guía, 1 intento).
    n = len(universo)
    print()
    print("=== Estimación del sondeo masivo contra el WS de Siscore ===")
    print(f"  {n} guías × 40-90 s ≈ {n * 40 / 3600:.1f}-{n * 90 / 3600:.1f} h en total")
    print(f"  (si se sondeara TODO el histórico de en curso, incluidas las de hoy)")

    # Solo las VIEJAS son candidatas realista a anulación (las de hace días
    # acaban de emitirse; casi seguro siguen en curso de verdad).
    viejas = [f for f in universo if (f.get("fecha_emision") or "")[:10] < str(hoy - __import__("datetime").timedelta(days=15))]
    print(f"  Solo las emitidas hace más de 15 días: {len(viejas)} "
          f"→ {len(viejas) * 40 / 3600:.1f}-{len(viejas) * 90 / 3600:.1f} h")
    for corte in (30, 60, 90):
        viejas2 = [f for f in universo if (f.get("fecha_emision") or "")[:10] < str(hoy - __import__("datetime").timedelta(days=corte))]
        print(f"  Emitidas hace más de {corte} días: {len(viejas2)}")

    print()
    print(f"Generado: {datetime.now().strftime('%Y-%m-%d %H:%M')} (hoy Colombia: {hoy})")


if __name__ == "__main__":
    main()