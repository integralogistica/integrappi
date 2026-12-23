# Reproducir el OT de la guía 801235894 como lo hace la Trazabilidad
# (Funciones/trazabilidad_guia.py:133-189) contra las DB reales.
import os
from pathlib import Path

# Cargar .env del repo (la conexión la leen bd_postgres/bd_cliente del entorno)
for linea in Path(__file__).parent.joinpath(".env").read_text(encoding="utf-8").splitlines():
    linea = linea.strip()
    if linea and not linea.startswith("#") and "=" in linea:
        k, v = linea.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip())

from rutas import indicadores_cliente as ic

import sys
g = sys.argv[1] if len(sys.argv) > 1 else "801235894"
tms = ic.guia_tms_placa(g)
print("TMS:", tms)
if not tms or not tms.get("fecha_emision"):
    print(">>> SIN fila TMS: el bloque OT NO se construye")
    raise SystemExit

fila_ot = {
    "guia": g,
    "estado": tms.get("estado"),
    "nombre_cliente": tms.get("nombre_cliente"),
    "destinatario": tms.get("destinatario"),
    "ciudad_origen": tms.get("ciudad_origen"),
    "departamento_origen": tms.get("departamento_origen"),
    "departamento_destino": tms.get("departamento_destino"),
    "fecha_carga": tms.get("fecha_carga"),
    "novedad_tms": tms.get("novedad_tms"),
    "fecha_emision": tms.get("fecha_emision"),
    "fecha_entrega": tms.get("fecha_entrega"),
    "fecha_cita": tms.get("fecha_cita"),
    "ciudad_destino": tms.get("ciudad_destino"),
    "hora_llegada": tms.get("hora_llegada"),
}
fila_ot["estado"], _ = ic._normalizar_estado(fila_ot["estado"])
ic._calcular_ot_filas([fila_ot])
for k in ("ot", "ot_acido", "ot_acido_vencida", "fecha_promesa", "origen_promesa",
          "fecha_promesa_tarifa", "fecha_cita_usada", "franja_cita", "no_cumplio_cita",
          "ot_pendiente", "ot_pendiente_vencida", "cumple_novedad", "anulada",
          "devolucion_total", "tipo_servicio", "ruta", "dias_habiles", "hora_llegada"):
    print(f"{k}: {fila_ot.get(k)!r}")
