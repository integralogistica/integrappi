"""Normaliza el campo vehEmpresaSat de la colección `vehiculos`.

Muchas fichas declaran la empresa satelital SATRACK con typos (SATACK,
SATRAS, SATRAK, espacios finales, razones sociales completas…). Este script
los unifica a "SATRACK" sin tocar las demás empresas (MAYASOFT, etc.).

Uso:
    python scripts/normalizar_empresa_satelital.py            # DRY-RUN: solo muestra
    python scripts/normalizar_empresa_satelital.py --aplicar  # corrige + respaldo JSON

El respaldo queda en scripts/backups/vehEmpresaSat_<fecha>.json con
{placa: valor_anterior} para poder revertir. La comparación es
strip().upper(): atrapa mayúsculas/minúsculas y espacios que no estén en
la lista.
"""
import json
import sys
from collections import Counter
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from bd.bd_cliente import bd_cliente  # noqa: E402

CANONICO = "SATRACK"

# Variantes declaradas typos de SATRACK (comparadas tras strip().upper()).
# Los últimos 4 confirmados por el usuario en el dry-run del 2026-12-15.
VARIANTES_SATRACK = {
    "SATACK", "SATARCK", "SATRA", "SATRAAK", "SATRAC", "SATRACK",
    "SATRACK COLOMBIA S.A.S", "SATRACK COLOMBIA SAS", "SATRACK S.A.S",
    "SATRACK SAS", "SATRACL", "SATRACT", "SATRAD", "SATRAK", "SATRAKC",
    "SATRAKK", "SATRAL", "SATRANS", "SATRAP", "SATRAS", "SATRASK",
    "STRACK", "STRAK", "ZATRAK", "WWW.SATRACK.COM", "SATRACK.COM",
    # Segunda tanda (2026-12-15, reporte del usuario tras re-ver el Excel).
    "SACTRACH", "SACTRACK", "SACTRAK", "SALTRCK", "SALTTRAKC",
}

APLICAR = "--aplicar" in sys.argv

coleccion = bd_cliente["integra"]["vehiculos"]

# Un solo barrido: doc a doc, decisión por valor normalizado.
docs = list(coleccion.find({"vehEmpresaSat": {"$exists": True, "$ne": None}},
                            {"placa": 1, "vehEmpresaSat": 1}))

valores = Counter()
correcciones = []  # [(id, placa, valor_original)]
for doc in docs:
    bruto = doc.get("vehEmpresaSat")
    if not isinstance(bruto, str) or not bruto.strip():
        continue
    clave = bruto.strip().upper()
    valores[clave] += 1
    if clave in VARIANTES_SATRACK and bruto != CANONICO:
        correcciones.append((doc["_id"], doc.get("placa", "???"), bruto))

print(f"{'VALOR (normalizado)':<28} N   ACCION")
print("-" * 52)
for valor, n in sorted(valores.items()):
    if valor == CANONICO:
        print(f"{valor:<28} {n:<3} (ya correcto)")
    elif valor in VARIANTES_SATRACK:
        print(f"{valor:<28} {n:<3} -> {CANONICO}")
    else:
        print(f"{valor:<28} {n:<3} INTACTA (no es variante de SATRACK)")

print("-" * 52)
print(f"A corregir: {len(correcciones)} vehículos")
if not APLICAR:
    print("\n[DRY-RUN] Nada se modificó. Corre con --aplicar para corregir.")
    sys.exit(0)

if not correcciones:
    print("\nNada que corregir.")
    sys.exit(0)

# Respaldo {placa: valor_anterior} antes de tocar nada.
respaldo = {placa: bruto for _, placa, bruto in correcciones}
carpeta = Path(__file__).resolve().parent / "backups"
carpeta.mkdir(exist_ok=True)
ruta_respaldo = carpeta / f"vehEmpresaSat_{datetime.now():%Y%m%d_%H%M%S}.json"
ruta_respaldo.write_text(json.dumps(respaldo, ensure_ascii=False, indent=2),
                         encoding="utf-8")
print(f"\nRespaldo: {ruta_respaldo} ({len(respaldo)} placas)")

for _id, placa, bruto in correcciones:
    coleccion.update_one({"_id": _id}, {"$set": {"vehEmpresaSat": CANONICO}})
print(f"Corregidos {len(correcciones)} vehículos -> '{CANONICO}'")

# Verificación final: ninguna variante sobrevive.
sobreviven = [d for d in coleccion.find({"vehEmpresaSat": {"$exists": True, "$ne": None}},
                                        {"vehEmpresaSat": 1})
              if isinstance(d.get("vehEmpresaSat"), str)
              and d["vehEmpresaSat"].strip().upper() in VARIANTES_SATRACK
              and d["vehEmpresaSat"] != CANONICO]
if sobreviven:
    print(f"⚠️ Quedaron sin corregir: {len(sobreviven)}")
else:
    print(f"✅ Verificado: todos los SATRACK quedaron como '{CANONICO}'.")
