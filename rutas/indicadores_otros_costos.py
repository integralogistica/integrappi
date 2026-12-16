# ── Indicadores del módulo Otros Costos (2026-12-16) ───────────────────────────
# Submódulo de gestión: qué tiene pendiente cada ÁREA del flujo (Operativo,
# Aprobación, Trámite Vulcano, Pago), cuánto tarda cada tramo y dónde está el
# cuello de botella. Un solo endpoint que devuelve las tres secciones:
#
#   pendientes   → foto de HOY sobre `otros_costos` (no depende del rango):
#                  cola por área, antigüedad (días calendario y hábiles) y las
#                  solicitudes más antiguas esperando acción.
#   tiempos      → sobre `historico_otros_costos` (pagadas cuyo pago cayó en el
#                  rango): duración de cada tramo del ciclo (promedio, mediana,
#                  n) y serie mensual del ciclo total.
#   devoluciones → rework de ese mismo período: cuántas pasaron por devolución,
#                  quién devuelve y cuánto engorda la devolución el ciclo.
#
# Router aparte (no engorda rutas/otros_costos.py): reutiliza por import su
# guard JWT (_actor_desde_token), _resolver_usuario, _requiere y las colecciones.
# ⚠️ Debe registrarse en main.py ANTES que ruta_otros_costos: si no, el catch-all
# GET /otros-costos/{consecutivo} se come /otros-costos/indicadores.
#
# La trazabilidad vive embebida en cada doc (aprobacion.fecha,
# tramite_vulcano_info.fecha, pago.fecha_pago, historial_movimientos[].fecha),
# así que NO hace falta ningún cambio de esquema. Los docs viejos que carezcan
# de algún campo simplemente quedan fuera de ese tramo (n menor, nunca 500).
#
# Vista GLOBAL del proceso (sin _scope_lectura): el indicador mide el flujo
# completo — si cada perfil solo viera su bandeja, el cuello de botella sería
# invisible. La proyección excluye datos bancarios y adjuntos.
import asyncio
import re
import statistics
from datetime import date, datetime, timedelta
from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, Query

from rutas.indicadores_cliente import _dias_habiles_entre, _hoy_colombia
from rutas.otros_costos import (
    _OFFSET_COLOMBIA,
    _actor_desde_token,
    _ahora_utc,
    _requiere,
    _resolver_usuario,
    col_activos,
    col_historico,
)

router = APIRouter(
    prefix="/otros-costos/indicadores",
    tags=["Otros Costos — Indicadores"],
    dependencies=[Depends(_actor_desde_token)],
)

PERFILES_INDICADORES_OC = {
    "ADMIN", "COORDINADOR", "CONTROL", "ANALISTA",
    "FINANCIERO", "OPERATIVO", "DESPACHADOR",
}

# Claves estables del contrato (el frontend las usa para íconos y colores).
AREAS = ("operativo", "aprobacion", "tramite", "pago")
ETIQUETAS_AREAS = {
    "operativo": "Operativo",
    "aprobacion": "Aprobación",
    "tramite": "Trámite Vulcano",
    "pago": "Pago",
}
# (Regla del usuario 2026-12-16) Cada tramo se rotula con el NOMBRE DEL ÁREA
# — Operativo, Aprobación, Trámite Vulcano, Pago: los mismos de las tarjetas
# de pendientes y los tabs (no el tramo técnico ni el rol). El DETALLE lleva
# el tramo que mide y quién lo ejecuta, para tooltips.
ETAPAS = (
    ("creacion_envio", "Operativo"),
    ("envio_aprobacion", "Aprobación"),
    ("aprobacion_tramite", "Trámite Vulcano"),
    ("tramite_pago", "Pago"),
    ("total", "Total (creación → pago)"),
)
DETALLES_ETAPAS = {
    "creacion_envio": "Creación → envío a aprobación (trabajo del propio Operativo)",
    "envio_aprobacion": "Envío → aprobación (respuesta de Coordinador/Control)",
    "aprobacion_tramite": "Aprobación → trámite Vulcano OK (marca el Analista)",
    "tramite_pago": "Trámite OK → pago registrado (lo registra Financiero)",
    "total": "Creación → pago",
}

RANGO_DEFAULT_DIAS = 90   # default: últimos 90 días
RANGO_MAXIMO_DIAS = 730   # tope duro del rango de fechas

# Proyección compacta: SOLO lo que usan los cálculos. Sin datos bancarios,
# sin adjuntos, sin observaciones. `historial_movimientos` completo porque el
# tramo envío→aprobación y las devoluciones viven SOLO ahí (find no tiene $map,
# pero los docs traen pocos eventos).
_PROY_PENDIENTES = {
    "consecutivo": 1, "estado": 1, "tramite_vulcano": 1,
    "created_at": 1, "valor_total": 1,
    "datos_servicio.cliente": 1,
    "aprobacion.fecha": 1, "tramite_vulcano_info.fecha": 1,
    "devolucion_info.fecha": 1, "devolucion_info.etapa": 1,
    "historial_movimientos": 1,
}
_PROY_TIEMPOS = {
    "consecutivo": 1, "created_at": 1, "valor_total": 1,
    "datos_servicio.cliente": 1,
    "aprobacion.fecha": 1, "tramite_vulcano_info.fecha": 1,
    "pago.fecha_pago": 1,
    "historial_movimientos": 1,
}


# ── Helpers puros (testeables sin Mongo) ──────────────────────────────────────

def _fecha(doc: dict, *camino: str) -> Optional[datetime]:
    """datetime de un camino anidado; None si falta o no es datetime."""
    cur = doc
    for campo in camino:
        if not isinstance(cur, dict):
            return None
        cur = cur.get(campo)
    return cur if isinstance(cur, datetime) else None


def _movs(doc: dict) -> list:
    """Eventos del historial con fecha datetime, ordenados por fecha."""
    movs = [
        m for m in (doc.get("historial_movimientos") or [])
        if isinstance(m, dict) and isinstance(m.get("fecha"), datetime)
    ]
    movs.sort(key=lambda m: m["fecha"])
    return movs


def _clasificar_pendiente(doc: dict):
    """(área, fecha_evento) de la cola actual. None si no espera acción
    (rechazadas/anuladas son terminales; los tramos históricos van aparte)."""
    estado = doc.get("estado")
    if estado in ("borrador", "devuelto"):
        # Devuelta: el reloj corre desde que la devolvieron, no desde que nació.
        base = _fecha(doc, "devolucion_info", "fecha") if estado == "devuelto" else None
        return "operativo", (base or _fecha(doc, "created_at"))
    if estado == "pendiente_aprobacion":
        # Varias devoluciones re-envían varias veces: el reloj corre desde el
        # ÚLTIMO envío.
        envios = [m["fecha"] for m in _movs(doc) if m.get("accion") == "envio_aprobacion"]
        return "aprobacion", (max(envios) if envios else _fecha(doc, "created_at"))
    if estado == "aprobado":
        tv = doc.get("tramite_vulcano")
        if tv == "pendiente":
            return "tramite", (_fecha(doc, "aprobacion", "fecha") or _fecha(doc, "created_at"))
        if tv == "ok":
            base = (_fecha(doc, "tramite_vulcano_info", "fecha")
                    or _fecha(doc, "aprobacion", "fecha")
                    or _fecha(doc, "created_at"))
            return "pago", base
    return None, None


def _resumen_pendientes(docs: list, ahora: datetime, hoy: date) -> dict:
    """Cola por área: total, promedio de días y las más antiguas (top 5)."""
    por_area: dict = {a: [] for a in AREAS}
    for doc in docs:
        area, base = _clasificar_pendiente(doc)
        if area is None or base is None:
            continue
        dias = max((ahora - base).total_seconds() / 86400.0, 0.0)
        base_col = (base + _OFFSET_COLOMBIA).date()
        por_area[area].append({
            "consecutivo": doc.get("consecutivo"),
            "cliente": ((doc.get("datos_servicio") or {}).get("cliente")),
            "valor_total": doc.get("valor_total") or 0,
            "estado": doc.get("estado"),
            "dias": round(dias, 1),
            "dias_habiles": _dias_habiles_entre(base_col, hoy),
            "fecha_evento": base.isoformat(),
            "_base": base,
        })

    resultado = {}
    for area, filas in por_area.items():
        filas.sort(key=lambda f: f["_base"])  # más antiguas primero
        if filas:
            prom_dias = sum(f["dias"] for f in filas) / len(filas)
            prom_hab = sum(f["dias_habiles"] for f in filas) / len(filas)
        else:
            prom_dias = prom_hab = 0.0
        resultado[area] = {
            "etiqueta": ETIQUETAS_AREAS[area],
            "total": len(filas),
            "prom_dias": round(prom_dias, 1),
            "prom_dias_habiles": round(prom_hab, 1),
            "valor_pendiente": sum(f["valor_total"] for f in filas),
            "mas_antiguas": [
                {k: v for k, v in f.items() if k != "_base"} for f in filas[:5]
            ],
        }
    return resultado


def _tramos_doc(doc: dict) -> dict:
    """Duración de cada tramo del ciclo de una solicitud PAGADA. None donde el
    doc no tiene el dato (docs viejos) — el tramo queda fuera del promedio."""
    creado = _fecha(doc, "created_at")
    aprob = _fecha(doc, "aprobacion", "fecha")
    pago = _fecha(doc, "pago", "fecha_pago")
    movs = _movs(doc)
    envios = [m["fecha"] for m in movs if m.get("accion") == "envio_aprobacion"]

    # Trámite: el ÚLTIMO evento antes del pago (una reversión ok→pendiente→ok
    # deja como fecha buena la del último ok). Fallback al campo del doc.
    if pago:
        trams = [m["fecha"] for m in movs
                 if m.get("accion") == "tramite_vulcano" and m["fecha"] <= pago]
        tramite_f = trams[-1] if trams else _fecha(doc, "tramite_vulcano_info", "fecha")
    else:
        tramite_f = _fecha(doc, "tramite_vulcano_info", "fecha")

    # Envío que la aprobación "cerró": el último envío ≤ aprobación (una
    # devolución re-envía y reinicia el tramo).
    if envios:
        previos = [f for f in envios if aprob is None or f <= aprob]
        ultimo_envio = (previos or envios)[-1]
    else:
        ultimo_envio = None

    def _delta(fin: Optional[datetime], ini: Optional[datetime]):
        return (fin - ini) if (fin is not None and ini is not None) else None

    return {
        "creacion_envio": _delta(envios[0] if envios else None, creado),
        "envio_aprobacion": _delta(aprob, ultimo_envio),
        "aprobacion_tramite": _delta(tramite_f, aprob),
        "tramite_pago": _delta(pago, tramite_f),
        "total": _delta(pago, creado),
    }


def _resumen_tiempos(docs: list) -> dict:
    """Promedio/mediana/n por tramo + serie mensual del ciclo total."""
    acum: dict = {clave: [] for clave, _ in ETAPAS}
    serie: dict = {}
    n_pagadas = 0
    for doc in docs:
        pago = _fecha(doc, "pago", "fecha_pago")
        if pago is None:
            continue
        n_pagadas += 1
        tramos = _tramos_doc(doc)
        for clave, delta in tramos.items():
            if delta is not None:
                acum[clave].append(delta)
        periodo = (pago + _OFFSET_COLOMBIA).strftime("%Y-%m")
        if tramos["total"] is not None:
            s = serie.setdefault(periodo, {"n": 0, "suma_dias": 0.0})
            s["n"] += 1
            s["suma_dias"] += tramos["total"].total_seconds() / 86400.0

    etapas = []
    for clave, etiqueta in ETAPAS:
        deltas = acum[clave]
        horas = [d.total_seconds() / 3600.0 for d in deltas]
        etapas.append({
            "clave": clave,
            "etiqueta": etiqueta,
            "detalle": DETALLES_ETAPAS[clave],
            "n": len(deltas),
            "prom_dias": round(sum(horas) / 24.0 / len(horas), 1) if horas else None,
            "mediana_dias": round(statistics.median(horas) / 24.0, 1) if horas else None,
            "prom_horas": round(sum(horas) / len(horas), 1) if horas else None,
        })

    serie_mensual = [
        {
            "periodo": periodo,
            "n": s["n"],
            "prom_dias_total": round(s["suma_dias"] / s["n"], 1),
        }
        for periodo, s in sorted(serie.items())
    ]
    return {"n_pagadas": n_pagadas, "etapas": etapas, "serie_mensual": serie_mensual}


def _resumen_devoluciones(docs: list, rechazadas_activas: int) -> dict:
    """Rework del período: devoluciones/rechazos y su costo en días del ciclo."""
    con_dev = 0
    eventos_dev = 0
    por_rol: dict = {}
    totales_con = []
    totales_sin = []
    for doc in docs:
        movs = _movs(doc)
        dev = [m for m in movs if m.get("accion") == "devolucion"]
        if dev:
            con_dev += 1
            eventos_dev += len(dev)
            for m in dev:
                rol = str(m.get("rol") or "—")
                por_rol[rol] = por_rol.get(rol, 0) + 1
        if _fecha(doc, "pago", "fecha_pago"):
            tramo_total = _tramos_doc(doc)["total"]
            if tramo_total is not None:
                (totales_con if dev else totales_sin).append(
                    tramo_total.total_seconds() / 86400.0
                )

    def _prom(valores):
        return round(sum(valores) / len(valores), 1) if valores else None

    return {
        "con_devolucion": con_dev,
        "eventos_devolucion": eventos_dev,
        "rechazadas": rechazadas_activas,
        "prom_dias_total_con_devolucion": _prom(totales_con),
        "prom_dias_total_sin_devolucion": _prom(totales_sin),
        "por_rol": sorted(
            ({"rol": rol, "eventos": n} for rol, n in por_rol.items()),
            key=lambda x: -x["eventos"],
        ),
    }


def _validar_rango(fecha_inicio: Optional[str], fecha_fin: Optional[str], hoy: date):
    """(date inicio, date fin) validados; defaults = últimos 90 días."""
    try:
        inicio = date.fromisoformat(fecha_inicio) if fecha_inicio else hoy - timedelta(days=RANGO_DEFAULT_DIAS - 1)
        fin = date.fromisoformat(fecha_fin) if fecha_fin else hoy
    except (ValueError, TypeError):
        raise HTTPException(status_code=400, detail="fecha_inicio/fecha_fin deben ir en formato YYYY-MM-DD.")
    if inicio > fin:
        raise HTTPException(status_code=400, detail="fecha_inicio no puede ser posterior a fecha_fin.")
    if (fin - inicio).days > RANGO_MAXIMO_DIAS:
        raise HTTPException(status_code=400, detail=f"El rango no puede superar {RANGO_MAXIMO_DIAS} días.")
    return inicio, fin


# ── Endpoint ──────────────────────────────────────────────────────────────────

@router.get("")
async def indicadores_flujo(
    fecha_inicio: Optional[str] = Query(None, description="YYYY-MM-DD (día Colombia). Default: hoy − 89 días."),
    fecha_fin: Optional[str] = Query(None, description="YYYY-MM-DD (día Colombia). Default: hoy."),
    cliente: Optional[str] = Query(None, description="Filtro sobre datos_servicio.cliente (regex)."),
    usuario: Optional[str] = Query(None, description="Vestigial: la identidad sale del JWT (se ignora)."),
):
    """Pendientes por área (foto de hoy) + tiempos por tramo y devoluciones del
    rango. Una sola llamada: las pendientes NO dependen del rango, los tiempos sí."""
    info = _resolver_usuario(usuario or "")
    _requiere(info, PERFILES_INDICADORES_OC, "ver los indicadores de Otros Costos")

    hoy = _hoy_colombia()
    f_inicio, f_fin = _validar_rango(fecha_inicio, fecha_fin, hoy)
    # Límites UTC del rango por día Colombia (patrón de _construir_filtro_listado).
    desde = datetime(f_inicio.year, f_inicio.month, f_inicio.day) + _OFFSET_COLOMBIA
    hasta = datetime(f_fin.year, f_fin.month, f_fin.day) + timedelta(days=1) + _OFFSET_COLOMBIA

    # Tiempos/devoluciones: pagadas cuyo PAGO cayó en el rango (ciclo cerrado
    # y auditable; lo en curso ya está en la sección de pendientes).
    filtro_pago = {"estado": "pagado", "pago.fecha_pago": {"$gte": desde, "$lt": hasta}}
    if cliente:
        filtro_pago["datos_servicio.cliente"] = {
            "$regex": re.escape(str(cliente).strip()), "$options": "i",
        }

    def _leer_pendientes():
        return list(col_activos.find({}, _PROY_PENDIENTES))

    def _leer_pagadas():
        return list(col_historico.find(filtro_pago, _PROY_TIEMPOS))

    def _contar_rechazadas():
        return col_activos.count_documents({"estado": "rechazado"})

    docs_pend, docs_hist, rechazadas = await asyncio.gather(
        asyncio.to_thread(_leer_pendientes),
        asyncio.to_thread(_leer_pagadas),
        asyncio.to_thread(_contar_rechazadas),
    )

    ahora = _ahora_utc()
    return {
        "success": True,
        "data": {
            "generado_en": ahora.isoformat(timespec="seconds"),
            "hoy_colombia": hoy.isoformat(),
            "filtro": {
                "fecha_inicio": f_inicio.isoformat(),
                "fecha_fin": f_fin.isoformat(),
                "cliente": cliente or None,
            },
            "pendientes": _resumen_pendientes(docs_pend, ahora, hoy),
            "tiempos": _resumen_tiempos(docs_hist),
            "devoluciones": _resumen_devoluciones(docs_hist, rechazadas),
        },
    }
