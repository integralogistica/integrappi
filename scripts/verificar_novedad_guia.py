"""Diagnóstico de UNA guía: de dónde sale su veredicto «Con novedad».

Uso: python scripts/verificar_novedad_guia.py 801231597
Read-only: consulta PG (informe_guias_tms) y Mongo (novedades_siscore,
novedades_justificadas_ot, guias_anuladas, citas_entrega, citas_agendadas).
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parents[1] / ".env")

import os

import psycopg2
import psycopg2.extras
from pymongo import MongoClient

GUIA = (sys.argv[1] if len(sys.argv) > 1 else "801231597").strip()

# ── PostgreSQL: la fila del TMS ──
pg = psycopg2.connect(
    host=os.environ["PG_HOST"], port=os.environ["PG_PORT"],
    dbname=os.environ["PG_DATABASE"], user=os.environ["PG_USUARIO"],
    password=os.environ["PG_CLAVE"], connect_timeout=15,
)
with pg, pg.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
    cur.execute(
        'SELECT guia, estado, novedad AS novedad_tms, fecha_emision, fecha_entrega, '
        'fecha_cita, fecha_carga, ciudad_destino, departamento_destino, destinatario, '
        'nombre_cliente, hora_llegada FROM informe_guias_tms WHERE guia = %s', (GUIA,)
    )
    fila = cur.fetchone()
pg.close()

print("═" * 70)
print(f"GUÍA {GUIA}")
print("═" * 70)
if not fila:
    print("❌ No existe en informe_guias_tms")
    sys.exit(0)
for k, v in dict(fila).items():
    print(f"  TMS.{k:24} = {v!r}")

# ── Mongo: las fuentes de novedad/cita ──
mongo = MongoClient(os.environ["MONGO_URI"])
integra = mongo[os.environ.get("MONGODB_DATABASE", "integra")]

print("─" * 70)
for colname, filtro in [
    ("novedades_siscore", {"guia": GUIA}),
    ("novedades_justificadas_ot", {"guia": GUIA}),
    ("guias_anuladas", {"guia": GUIA.upper()}),
    ("citas_entrega", {"guia": GUIA}),
    ("citas_agendadas", {"guia": GUIA}),
]:
    doc = integra[colname].find_one(filtro, {"_id": 0})
    print(f"  {colname:26} → {doc if doc else '(no está)'}")

# ── Veredicto: reproducir la rama que dispara _calcular_ot_filas ──
print("─" * 70)
estado = str(fila.get("estado") or "").strip().upper()
nov_tms = str(fila.get("novedad_tms") or "").upper()
entrega = fila.get("fecha_entrega")
nov_siscore = integra["novedades_siscore"].find_one({"guia": GUIA}, {"_id": 0, "motivo": 1})
motivo = (nov_siscore or {}).get("motivo")
anulada_doc = integra["guias_anuladas"].find_one({"guia": GUIA.upper()})

if estado == "ANULADA" or anulada_doc:
    print("VEREDICTO: «Con novedad» por ANULADA (WS en vivo o estado del informe)")
elif "DEVOLUCION TOTAL" in nov_tms:
    print("VEREDICTO: «Con novedad» por DEVOLUCION TOTAL en la columna novedad del TMS")
elif ("REHUSADO" in nov_tms or "REPROGRAMADO" in nov_tms) and entrega:
    print("VEREDICTO: «Con novedad» por REHUSADO/REPROGRAMADO ya entregada")
elif motivo and motivo != "CITA RECHAZADA POR TIEMPOS DE TRANSITO":
    print(f"VEREDICTO: «Con novedad» por novedades_siscore motivo = {motivo!r}")
elif motivo == "CITA RECHAZADA POR TIEMPOS DE TRANSITO":
    print("VEREDICTO: CITA RECHAZADA POR TIEMPOS DE TRANSITO → NO auto-cumple (se juzga la promesa)")
elif integra["novedades_justificadas_ot"].find_one({"guia": GUIA}):
    print("VEREDICTO: segmento «Con novedad» por JUSTIFICADA manual de /NovedadesOT")
else:
    print("VEREDICTO: sin novedad — se juzga por cita o promesa")
