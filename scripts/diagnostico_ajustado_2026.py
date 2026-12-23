"""Diagnóstico: % OT AJUSTADO por mes del 2026 (Kabi) con la MISMA lógica del
backend (guias_minimas_cliente + _calcular_ot_filas + _serie_ot), + drill-down
de las guías que no cumplen por mes. Solo lectura."""
import sys
from collections import defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from bd.bd_postgres import guias_minimas_cliente
from rutas.indicadores_cliente import (
    CLIENTES,
    _calcular_ot_filas,
    _serie_ot,
    _adjuntar_novedades,
)

nombres = CLIENTES["fresenius-kabi"]["pg_nombres"]
minimas = guias_minimas_cliente(nombres, [2026], [])
print(f"filas Kabi 2026: {len(minimas)}")
_calcular_ot_filas(minimas)
serie = _serie_ot(minimas, 7)

print(f"\n{'mes':7} {'%ajust':>6} {'cumpl':>6} {'noCum':>6} {'nov':>5} {'devT':>5} {'pend':>5} {'pendV':>5} {'noAp':>5} {'eval':>6}")
for b in serie:
    pct = round((b["cumplieron"] + b["conNovedad"] + b["devolucionTotal"]) / b["evaluables"] * 100, 1) if b["evaluables"] else None
    print(f"{b['periodo']:7} {str(pct):>6} {b['cumplieron']:>6} {b['noCumplieron']:>6} {b['conNovedad']:>5} {b['devolucionTotal']:>5} {b['pendientes']:>5} {b['pendientesVencidas']:>5} {b['noAplica']:>5} {b['evaluables']:>6}")

# ── Drill: noCumplieron por mes, categorizadas ──────────────────────────────
categorias = defaultdict(lambda: defaultdict(int))
ejemplos = defaultdict(list)
for f in minimas:
    if f.get("ot") != 0 or f.get("novedad") or f.get("cumple_novedad") or f.get("devolucion_total"):
        continue
    mes = (f.get("fecha_emision") or "")[:7]
    if not mes:
        continue
    entrega = str(f.get("fecha_entrega_usada") or "")[:10]
    emision = str(f.get("fecha_emision") or "")[:10]
    origen = f.get("origen_promesa")
    try:
        import datetime as _dt
        dias_retraso = (_dt.date.fromisoformat(entrega) - _dt.date.fromisoformat(str(f.get("fecha_promesa"))[:10])).days if entrega and f.get("fecha_promesa") else None
    except ValueError:
        dias_retraso = None
    if origen == "CITA":
        cat = "vs CITA"
    elif dias_retraso is not None and dias_retraso > 45:
        cat = "entrega tardia >45d"
    elif dias_retraso is not None and dias_retraso > 15:
        cat = "entrega tardia 16-45d"
    else:
        cat = "tardia <=15d"
    categorias[mes][cat] += 1
    if len(ejemplos[(mes, cat)]) < 3:
        ejemplos[(mes, cat)].append(
            f"{f.get('guia')} ent={entrega} prom={str(f.get('fecha_promesa'))[:10]} "
            f"orig={origen} estado={f.get('estado')} nov_tms={str(f.get('novedad_tms'))[:40]!r}"
        )

print("\nnoCumplieron (ot=0 sin novedad) por mes y categoria:")
for mes in sorted(categorias):
    print(f"  {mes}: " + ", ".join(f"{c}: {n}" for c, n in sorted(categorias[mes].items(), key=lambda x: -x[1])))

print("\nejemplos 'entrega tardia >45d' (cierre de pendientes viejas):")
for (mes, cat), lst in sorted(ejemplos.items()):
    if cat == "entrega tardia >45d":
        for e in lst[:2]:
            print(f"  [{mes}] {e}")
