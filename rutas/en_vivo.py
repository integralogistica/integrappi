"""
Eventos EN VIVO (SSE) del módulo de Revisión (2026-12-05).

Alimenta el dashboard «Torre de Control» de /revision/indicadores pensado
para dejarse abierto en un TV: KPIs del día, tablero de actividad (qué
placa cambió de estado, qué conductor se registró) y las placas más
viejas de cada bandeja.

Diseño (decisión 2026-12-05, tras el OOM del 1-dic en Render):

- **Un solo poller por proceso**: un hilo daemon que cada ENVIVO_POLL_SEG
  (10s) lee la flota (cientos de docs, proyección mínima) y difiere contra
  la instantánea anterior. Ningún endpoint de mutación se toca: los
  eventos se DETECTAN, no se emiten — sobrevive a workers, restarts y
  cambios hechos por vías nuevas.
- **El hilo solo vive mientras haya suscriptores**: sin TVs conectados no
  hay lecturas a Mongo (tras unos segundos sin nadie, el hilo muere y se
  re-crea en la próxima conexión).
- **SSE, no WebSockets**: la pantalla solo recibe. Reconexión gratis por
  el navegador (EventSource) y nada de stateful bidireccional en Render.
- Cada suscriptor tiene su queue acotada: un TV lento pierde eventos, no
  memoria del server.
"""

import os
import queue
import threading
import time
from datetime import datetime, timedelta, timezone

from bson import ObjectId
from fastapi import APIRouter
from fastapi.responses import StreamingResponse

from bd.bd_cliente import bd_cliente

bd = bd_cliente["integra"]
coleccion_vehiculos = bd["vehiculos"]
coleccion_conductores = bd["conductores"]
coleccion_baseusuarios = bd["baseusuarios"]

ruta_en_vivo = APIRouter(prefix="/vehiculos", tags=["Revisión · En vivo"])

# Cadencia del poller y del latido SSE (comentario keep-alive).
POLL_SEG = float(os.getenv("ENVIVO_POLL_SEG", "10"))
LATIDO_SEG = 15
# Vueltas sin suscriptores antes de apagar el hilo (≈ POLL_SEG × N).
VUELTAS_APAGADO = 3

# Colombia = UTC−5 fijo (misma regla que _OFFSET_COLOMBIA de vehiculos.py:
# Render corre en UTC y el día calendario de la operación es el local).
_OFFSET_COLOMBIA = timedelta(hours=5)

# Etiquetas + colores por estado para el tablero (espejo de
# ESTADOS_REGISTRO_DIA de vehiculos.py: acá plano para no importar el
# módulo completo y sus dependencias pesadas en los tests).
ESTADO_VIVO = {
    "aprobado": ("Aprobado", "#15803d"),
    "completado_revision": ("En revisión", "#9a3412"),
    "devuelto": ("Devuelto", "#f87171"),
    "registro_incompleto": ("Pendiente conductor", "#b91c1c"),
    "en_actualizacion": ("En actualización", "#fb923c"),
    "inactivo": ("Inactivo", "#94a3b8"),
    "rechazado": ("Rechazado", "#475569"),
}


def _etiqueta_estado(estado):
    return ESTADO_VIVO.get(estado, (estado or "sin estado", "#94a3b8"))[0]


def _iso_utc(dt):
    """datetime naive-UTC (así guarda Mongo) → ISO con Z. Las fechas aware
    (p. ej. ObjectId.generation_time) se normalizan antes."""
    if dt is None:
        return None
    if getattr(dt, "tzinfo", None) is not None:
        dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _gen_time_utc(oid):
    """generation_time es aware-UTC → naive-UTC para comparar con Mongo."""
    gt = ObjectId(oid).generation_time  # aware UTC
    return gt.replace(tzinfo=None)


def _dia_colombia(dt):
    return (dt - _OFFSET_COLOMBIA).date()


def _nombre_usuario(usuario_integra):
    """Best-effort: id (de baseusuarios O de la cuenta de un conductor) →
    nombre legible para el tablero. Nunca lanza (el tablero no se cae por un
    lookup)."""
    if not usuario_integra:
        return None
    try:
        filtro = {"_id": ObjectId(str(usuario_integra))}
    except Exception:
        return str(usuario_integra)[:24]
    try:
        doc = coleccion_baseusuarios.find_one(filtro, {"nombre": 1, "usuario": 1})
        if doc:
            return doc.get("nombre") or doc.get("usuario")
    except Exception:
        pass
    # El actor puede ser un CONDUCTOR (cambio hecho desde su panel): su
    # cuenta vive en `conductores`, no en baseusuarios.
    try:
        doc = coleccion_conductores.find_one(filtro, {"nombre": 1})
        if doc and doc.get("nombre"):
            return doc["nombre"]
    except Exception:
        pass
    return str(usuario_integra)[:24]


# ══════════════════════════════════════════════════════════════════════
# PANEL: KPIs del día + más viejos (función pura — testeable sin hilos)
# ══════════════════════════════════════════════════════════════════════

def calcular_panel(docs_vehiculos):
    """KPIs del día (Colombia) y las placas DEMORADAS (bandejas de espera)
    con quién las atendió, a partir de un barrido de la flota (proyección
    mínima). `demoradas` es una lista PLANA ordenada de más vieja a más
    nueva: los rangos (+1 semana, +2 semanas…) los arma el front."""
    hoy = _dia_colombia(datetime.utcnow())
    kpis = {
        "registradas_hoy": 0,
        "aprobadas_hoy": 0,
        "devueltas_hoy": 0,
        "en_revision": 0,
        "pendientes_conductor": 0,
        "en_actualizacion": 0,
        "flota_aprobada": 0,
        "total_flota": 0,
    }
    demoradas = []
    ahora = datetime.utcnow()

    for doc in docs_vehiculos:
        kpis["total_flota"] += 1
        estado = doc.get("estadoIntegra")

        _id = doc.get("_id")
        if isinstance(_id, ObjectId):
            if _dia_colombia(_gen_time_utc(_id)) == hoy:
                kpis["registradas_hoy"] += 1

        if estado == "aprobado":
            kpis["flota_aprobada"] += 1
        elif estado == "completado_revision":
            kpis["en_revision"] += 1
        elif estado == "registro_incompleto":
            kpis["pendientes_conductor"] += 1
        elif estado == "en_actualizacion":
            kpis["en_actualizacion"] += 1

        fecha_estado = doc.get("fechaEstado")
        if isinstance(fecha_estado, datetime):
            if _dia_colombia(fecha_estado) == hoy:
                if estado == "aprobado":
                    kpis["aprobadas_hoy"] += 1
                elif estado == "devuelto":
                    kpis["devueltas_hoy"] += 1
            # Placas esperando en bandejas activas: quién las movió por
            # última vez (usuarioIntegra) es quien «atendió».
            if estado in ("completado_revision", "registro_incompleto") and doc.get("placa"):
                demoradas.append({
                    "placa": doc["placa"],
                    "estado": estado,
                    "fecha": _iso_utc(fecha_estado),
                    "usuario": _nombre_usuario(doc.get("usuarioIntegra")),
                })

    demoradas.sort(key=lambda d: d["fecha"])
    return {
        "kpis": kpis,
        "demoradas": demoradas[:300],  # cota defensiva (flota = cientos)
        "generado": _iso_utc(ahora),
    }


# ══════════════════════════════════════════════════════════════════════
# DIFF de instantáneas (función pura — testeable sin hilos)
# ══════════════════════════════════════════════════════════════════════

def diff_instantaneas(veh_prev, cond_prev, docs_vehiculos, docs_conductores):
    """Comparación de la flota/cuentas contra la instantánea anterior →
    eventos del tablero. El PRIMER barrido (prev is None) NO emite nada:
    solo siembra (los eventos históricos van en el «hola» del SSE)."""
    eventos = []
    ahora = _iso_utc(datetime.utcnow())

    if veh_prev is not None:
        actuales = {d.get("placa"): d for d in docs_vehiculos if d.get("placa")}
        for placa, doc in actuales.items():
            estado = doc.get("estadoIntegra")
            if placa not in veh_prev:
                eventos.append({
                    "tipo": "nuevo_vehiculo", "placa": placa,
                    "estado": estado, "fecha": ahora,
                })
            elif veh_prev[placa] != estado:
                eventos.append({
                    "tipo": "cambio_estado", "placa": placa,
                    "antes": veh_prev[placa], "estado": estado,
                    "usuario": _nombre_usuario(doc.get("usuarioIntegra")),
                    "fecha": ahora,
                })
        for placa in veh_prev:
            if placa not in actuales:
                eventos.append({
                    "tipo": "vehiculo_eliminado", "placa": placa, "fecha": ahora,
                })

    if cond_prev is not None:
        actuales_cond = {str(d.get("_id")): d for d in docs_conductores}
        for cid, doc in actuales_cond.items():
            if cid not in cond_prev:
                eventos.append({
                    "tipo": "nuevo_conductor",
                    "nombre": doc.get("nombre") or "Conductor",
                    "regional": doc.get("regional"),
                    "fecha": ahora,
                })

    return eventos


# ══════════════════════════════════════════════════════════════════════
# BROKER: suscriptores + hilo poller único por proceso
# ══════════════════════════════════════════════════════════════════════

class _EstadoVivo:
    def __init__(self):
        self.bloqueo = threading.Lock()
        self.suscriptores = set()      # queue.Queue por cliente SSE
        self.hilo = None
        self.veh_prev = None           # {placa: estadoIntegra}
        self.cond_prev = None          # {id_str: True}
        self.panel_prev = None         # último panel difundido (sin «generado»)


_estado = _EstadoVivo()


def _publicar(evento):
    with _estado.bloqueo:
        suscriptores = list(_estado.suscriptores)
    for q in suscriptores:
        try:
            q.put_nowait(evento)
        except queue.Full:
            pass  # TV lento: pierde el evento, no la memoria del server


def _leer_flota():
    return list(coleccion_vehiculos.find(
        {}, {"placa": 1, "estadoIntegra": 1, "fechaEstado": 1, "usuarioIntegra": 1}))


def _leer_conductores():
    return list(coleccion_conductores.find({}, {"nombre": 1, "regional": 1}))


def _bucle_poller():
    vueltas_huerfano = 0
    while True:
        try:
            with _estado.bloqueo:
                hay_alguien = bool(_estado.suscriptores)
            if not hay_alguien:
                vueltas_huerfano += 1
                if vueltas_huerfano >= VUELTAS_APAGADO:
                    # Nadie mira: reset de instantáneas (la próxima conexión
                    # re-siembra) y el hilo muere. Se re-crea al conectar.
                    _estado.veh_prev = None
                    _estado.cond_prev = None
                    _estado.panel_prev = None
                    with _estado.bloqueo:
                        if not _estado.suscriptores:
                            _estado.hilo = None
                            return
                time.sleep(POLL_SEG)
                continue
            vueltas_huerfano = 0

            docs_veh = _leer_flota()
            docs_cond = _leer_conductores()

            eventos = diff_instantaneas(
                _estado.veh_prev, _estado.cond_prev, docs_veh, docs_cond)
            for evento in eventos:
                _publicar(evento)

            panel = calcular_panel(docs_veh)
            sin_sello = {k: v for k, v in panel.items() if k != "generado"}
            if _estado.panel_prev != sin_sello:
                _estado.panel_prev = sin_sello
                _publicar({"tipo": "panel", **panel})

            _estado.veh_prev = {
                d.get("placa"): d.get("estadoIntegra")
                for d in docs_veh if d.get("placa")
            }
            _estado.cond_prev = {str(d.get("_id")): True for d in docs_cond}
        except Exception as e:  # el poller NUNCA muere por un error de Mongo
            print(f"[en-vivo] error del poller: {e}")
        time.sleep(POLL_SEG)


def _asegurar_poller():
    with _estado.bloqueo:
        if _estado.hilo is not None and _estado.hilo.is_alive():
            return
        _estado.hilo = threading.Thread(
            target=_bucle_poller, daemon=True, name="en-vivo-poller")
        _estado.hilo.start()


def _feed_reciente(limite=15):
    """Semilla del tablero para quien acaba de conectar: los últimos cambios
    de estado (fechaEstado) y conductores nuevos, reconstruidos de Mongo."""
    entradas = []
    for doc in _leer_flota():
        fecha = doc.get("fechaEstado")
        if isinstance(fecha, datetime) and doc.get("placa"):
            entradas.append((fecha, {
                "tipo": "cambio_estado",
                "placa": doc["placa"],
                "estado": doc.get("estadoIntegra"),
                "usuario": _nombre_usuario(doc.get("usuarioIntegra")),
                "fecha": _iso_utc(fecha),
            }))
    conductores = _leer_conductores()
    for doc in conductores:
        _id = doc.get("_id")
        if isinstance(_id, ObjectId):
            entradas.append((_gen_time_utc(_id), {
                "tipo": "nuevo_conductor",
                "nombre": doc.get("nombre") or "Conductor",
                "regional": doc.get("regional"),
                "fecha": _iso_utc(_gen_time_utc(_id)),
            }))
    entradas.sort(key=lambda par: par[0], reverse=True)
    return [entrada for _, entrada in entradas[:limite]]


def _evento_sse(tipo, datos):
    import json
    carga = dict(datos)
    carga["tipo"] = tipo
    return f"event: {tipo}\ndata: {json.dumps(carga, ensure_ascii=False)}\n\n"


# ══════════════════════════════════════════════════════════════════════
# ENDPOINT SSE
# ══════════════════════════════════════════════════════════════════════

@ruta_en_vivo.get("/en-vivo")
def eventos_en_vivo():
    """Canal SSE del tablero de /revision/indicadores. Emite:

    - event: hola    → semillas: feed reciente + catálogo de estados.
    - event: panel   → KPIs del día + más viejos (cuando cambian).
    - event: nuevo_vehiculo / cambio_estado / vehiculo_eliminado /
              nuevo_conductor → filas del tablero.
    - comentarios `: latido` cada LATIDO_SEG para mantener viva la
      conexión a través de proxies.
    """
    propia = queue.Queue(maxsize=100)
    with _estado.bloqueo:
        _estado.suscriptores.add(propia)
    _asegurar_poller()

    def flujo():
        try:
            # Panel fresco inmediato (sin esperar el primer tick del poller).
            try:
                panel = calcular_panel(_leer_flota())
                _estado.panel_prev = {
                    k: v for k, v in panel.items() if k != "generado"}
                yield _evento_sse("panel", panel)
            except Exception as e:
                print(f"[en-vivo] panel inicial falló: {e}")
            try:
                yield _evento_sse("hola", {
                    "feed": _feed_reciente(),
                    "estados": [
                        {"estado": estado, "etiqueta": etiqueta, "color": color}
                        for estado, (etiqueta, color) in ESTADO_VIVO.items()
                    ],
                })
            except Exception as e:
                print(f"[en-vivo] semilla del feed falló: {e}")

            while True:
                try:
                    evento = propia.get(timeout=LATIDO_SEG)
                except queue.Empty:
                    yield ": latido\n\n"
                    continue
                yield _evento_sse(evento.get("tipo", "evento"), evento)
        finally:
            with _estado.bloqueo:
                _estado.suscriptores.discard(propia)

    return StreamingResponse(
        flujo(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
