from fastapi import APIRouter, HTTPException, UploadFile, File, Form
from pydantic import BaseModel
from typing import List, Optional
import httpx
import logging
from datetime import datetime, timedelta, timezone

# Colombia = UTC-5 (sin horario de verano). El servidor corre en UTC y Mongo guarda
# los datetime como instantes UTC, por lo que los filtros por "día" deben alinearse
# al día Colombia sumando estas 5 h a los límites (que Mongo interpreta como UTC).
_OFFSET_COLOMBIA = timedelta(hours=5)
from dotenv import load_dotenv
import os
import unicodedata
import pandas as pd
from pymongo import MongoClient
from Funciones.whatsapp_utils_integra import enviar_template_sync

load_dotenv()

router = APIRouter(prefix="/siscore", tags=["Siscore"])
logger = logging.getLogger(__name__)

# ── Hora confiable desde internet ────────────────────────────────────────────
# Hay PCs/servidores con el reloj desfasado. Para registrar fechas exactas (envío,
# aprobación, etc.) se obtiene la hora UTC real del header 'Date' de servidores
# confiables, cacheando el offset frente al reloj local (re-sync cada 10 min) y
# cayendo al reloj local si no hay internet. El sistema guarda fechas como UTC
# naive; la zona Colombia (UTC-5) se aplica al mostrarlas.
_HORA_CACHE = {'offset': None, 'ultima_sync': None}  # offset = hora_internet_utc - hora_local
_SERVIDORES_HORA = [
    'https://www.google.com/generate_204',
    'https://www.gstatic.com/generate_204',
    'https://cloudflare.com/cdn-cgi/trace',
]


def _leer_hora_internet_utc() -> Optional[datetime]:
    """Lee la hora GMT/UTC exacta del header 'Date' de un servidor confiable (o None)."""
    from email.utils import parsedate_to_datetime
    for url in _SERVIDORES_HORA:
        try:
            r = httpx.get(url, timeout=2.5, follow_redirects=True)
            date_header = r.headers.get('date')
            if date_header:
                dt = parsedate_to_datetime(date_header)  # aware (GMT)
                return dt.astimezone(timezone.utc).replace(tzinfo=None)  # naive UTC
        except Exception:
            continue
    return None


def _hora_confiable_utc() -> datetime:
    """Hora UTC actual confiable (internet con cache del offset; fallback reloj local)."""
    ahora_local = datetime.now()
    cache = _HORA_CACHE
    necesita_sync = (
        cache['offset'] is None
        or cache['ultima_sync'] is None
        or (ahora_local - cache['ultima_sync']).total_seconds() > 600
    )
    if necesita_sync:
        hora_internet = _leer_hora_internet_utc()
        if hora_internet is not None:
            cache['offset'] = hora_internet - datetime.now()
            cache['ultima_sync'] = datetime.now()
    if cache['offset'] is not None:
        return datetime.now() + cache['offset']
    return datetime.now()

# Conexión MongoDB
MONGO_URI = os.environ.get("MONGO_URI", "mongodb://localhost:27017")
from bd.bd_cliente import bd_cliente
client = bd_cliente
db = client["integra"]
coleccion_solicitudes = db["solicitud_veh_medical"]
coleccion_tramites = db["tramite_fmc"]
coleccion_tarifas = db["fletes_rutas_fmc"]
coleccion_divipolas = db["divipolas"]
coleccion_pedidos_medical = db["pedidos_medical"]
coleccion_historico = db["pedidos_medical_historico"]
coleccion_anulados = db["pedidos_anulados"]
coleccion_causales = db["causales"]
coleccion_baseusuarios = db["baseusuarios"]

# ── Bloqueo por municipio restringido (activable por .env) ─────────────────────
# Con VALIDAR_MUNICIPIOS_RESTRINGIDOS=SI, una planilla de FUNZA o JUAN MINA
# (Barranquilla) cuyo campo Municipio tenga VARIOS municipios mezclados y uno de
# ellos sea BOGOTA (caso FUNZA) o BARRANQUILLA (caso JUAN MINA) NO puede quedar
# en PREAPROBADO: pasa a REQUIERE_APROBACION_COORDINADOR (aprueban COORDINADOR,
# CONTROL o ADMIN), igual que cuando el flete excede el teórico.
# Con la variable ausente o en NO, todo funciona como antes del cambio.
PARES_REGIONAL_MUNICIPIO = {
    "FUNZA": "BOGOTA",
    "JUAN MINA": "BARRANQUILLA",    # bodega de BARRANQUILLA (regional guardada del OPERATIVO)
    "BARRANQUILLA": "BARRANQUILLA",
}


def _bloqueo_municipios_activo() -> bool:
    return str(os.getenv("VALIDAR_MUNICIPIOS_RESTRINGIDOS", "NO")).strip().upper() in {"SI", "TRUE", "1", "ON"}


def _normalizar_municipio_txt(t) -> str:
    """Normaliza quitando acentos (BOGOTÁ → BOGOTA), espacios y mayúsculas."""
    s = unicodedata.normalize("NFD", str(t or "")).encode("ascii", "ignore").decode("ascii")
    return s.strip().upper()


def _requiere_autorizacion_municipio(doc: dict) -> bool:
    """True si el documento aplica al bloqueo por municipio restringido:
    regional FUNZA/JUAN MINA, VARIOS municipios en el campo Municipio y uno de
    ellos es el municipio restringido de esa regional."""
    if not _bloqueo_municipios_activo():
        return False
    regional = _normalizar_municipio_txt(doc.get("regional"))
    if not regional:
        # Fallback: prefijo del consecutivo (FUNZA-..., BARRANQUILLA-...)
        regional = _normalizar_municipio_txt(str(doc.get("consecutivo") or "").split("-")[0])
    municipio_restringido = PARES_REGIONAL_MUNICIPIO.get(regional)
    if not municipio_restringido:
        return False
    con_pedidos = doc.get("municipios_con_pedidos") or {}
    if con_pedidos:
        municipios = list(con_pedidos.keys())
    else:
        municipios = [m.strip() for m in str(doc.get("municipios_destino_lista") or "").split(",") if m.strip()]
    if len(municipios) <= 1:
        return False  # Municipio único (aunque sea el restringido): flujo normal
    return any(_normalizar_municipio_txt(m) == municipio_restringido for m in municipios)


# ── Autorización CONTROL por uso del vehículo (2026-11-19) ────────────────────
# Si el % de uso del vehículo solicitado (peso_real ÷ tope del tipo, la misma
# columna «% Uso» de la web) es menor al 50%, la planilla NO puede quedar en
# PREAPROBADO ni en REQUIERE_APROBACION_COORDINADOR aunque el flete cumpla:
# pasa a REQUIERE_APROBACION_CONTROL (aprueban solo CONTROL/ADMIN). Sin tipo
# evaluable (sin tope conocido) la regla no aplica.
UMBRAL_USO_CONTROL = 0.5


def _uso_vehiculo_planilla(doc: dict):
    """% de uso del vehículo como DECIMAL (peso_real ÷ tope del tipo solicitado);
    None si el tipo no tiene tope conocido. Espejo de usoVehiculoSolicitado del
    frontend y de los topes de indicadores_costo_operacion."""
    from rutas.indicadores_costo_operacion import TOPES_TIPO_VEH, _tipo_solicitado
    tope = TOPES_TIPO_VEH.get(
        _tipo_solicitado(doc.get("tipo_veh_sicetac") or doc.get("tipo_vehiculo"))
    )
    if not tope:
        return None
    try:
        return float(doc.get("peso_real") or 0) / tope
    except (TypeError, ValueError):
        return None


def _requiere_autorizacion_control_uso(doc: dict) -> bool:
    uso = _uso_vehiculo_planilla(doc)
    return uso is not None and uso < UMBRAL_USO_CONTROL


def _aplicar_regla_uso_control(estado, doc: dict, origen: str = ""):
    """Sube PREAPROBADO / REQUIERE_APROBACION_COORDINADOR a
    REQUIERE_APROBACION_CONTROL cuando el uso del vehículo queda por debajo
    del umbral (gana el estado más restrictivo, igual que el sobrecosto >7%).
    CREADO/APROBADO/CONTROL pasan sin cambio."""
    if estado in ("PREAPROBADO", "REQUIERE_APROBACION_COORDINADOR") \
            and _requiere_autorizacion_control_uso(doc):
        uso_pct = round((_uso_vehiculo_planilla(doc) or 0) * 100, 1)
        logger.info(
            f"[USO<50%] Planilla {doc.get('planilla')} ({doc.get('consecutivo')}): "
            f"uso {uso_pct}% → REQUIERE_APROBACION_CONTROL {origen}".strip()
        )
        return "REQUIERE_APROBACION_CONTROL"
    return estado


@router.get("/nombres-usuarios")
async def obtener_nombres_usuarios():
    """Mapa {USUARIO: nombre} de baseusuarios (solo esos dos campos). Lo consulta el
    frontend al cargar SolicitudVehiculos/HistóricoPedidos para mostrar el NOMBRE de
    las personas (no el username) en trazabilidad y avisos, incluso sobre estado local
    recién actualizado donde los campos *_nombre del backend aún no llegan."""
    return {
        str(u.get("usuario", "")).upper(): (u.get("nombre") or "").strip()
        for u in coleccion_baseusuarios.find({}, {"usuario": 1, "nombre": 1, "_id": 0})
        if u.get("usuario")
    }


@router.get("/config-municipios-restringidos")
async def config_municipios_restringidos():
    """Config del bloqueo por municipio para el frontend (se consulta al cargar la página;
    permite prender/apagar con la variable de entorno SIN re-desplegar el frontend)."""
    return {
        "activo": _bloqueo_municipios_activo(),
        "pares": PARES_REGIONAL_MUNICIPIO,
    }


# ── Valor planeado Medical (2026-12-09) ──────────────────────────────────────
# Solo para el cliente FRESENIUS MEDICAL CARE: valor_planeado_medical =
# cajas de ese cliente que lleva el vehículo × VALOR_CAJA_MEDICAL (env, default
# $15.395). Se calcula y persiste AL GUARDAR (guardar-busqueda/fusión/división),
# NO on-the-fly: si la tarifa cambia en el futuro, lo ya guardado queda como
# quedó (los históricos previos a esta fecha simplemente no traen el campo).
def _valor_caja_medical() -> float:
    try:
        return float(os.getenv("VALOR_CAJA_MEDICAL", "15395"))
    except (TypeError, ValueError):
        return 15395.0


def _cajas_cliente_medical(resultado: dict) -> int:
    """Cajas (piezas) de FRESENIUS MEDICAL CARE que lleva el vehículo: suma las
    piezas de los registros_detalle con ese cliente (en fusiones, las de cada
    original embebido); sin detalle, las piezas de la planilla si su cliente
    origen es FMC. Robusto a mayúsculas/tildes (usa _normalizar_texto_simple)."""
    def _piezas(v) -> int:
        try:
            return int(float(v or 0))
        except (TypeError, ValueError):
            return 0

    def _de_datos(d: dict) -> int:
        detalle = d.get("registros_detalle") or []
        total = sum(
            _piezas(reg.get("Piezas"))
            for reg in detalle
            if _normalizar_texto_simple(reg.get("Cliente Origen")) == "FRESENIUS MEDICAL CARE"
        )
        if total > 0:
            return total
        if _normalizar_texto_simple(d.get("cliente_origen")) == "FRESENIUS MEDICAL CARE":
            return _piezas(d.get("piezas"))
        return 0

    fi = resultado.get("fusion_info") or {}
    if fi.get("es_fusionada"):
        return sum(_de_datos(o) for o in (fi.get("datos_originales") or []))
    return _de_datos(resultado)


def _calcular_valor_planeado_medical(resultado: dict):
    """valor_planeado_medical del resultado, o None si no lleva cajas de FMC."""
    cajas = _cajas_cliente_medical(resultado)
    return round(cajas * _valor_caja_medical()) if cajas > 0 else None


@router.get("/config-valor-planeado")
async def config_valor_planeado():
    """Tarifa por caja de FMC para que el frontend calcule el valor planeado de
    planillas aún no guardadas (búsquedas nuevas/fusiones). El valor persistido
    en Mongo es el que manda; cambiar la variable no re-calcula el pasado."""
    return {"valor_caja_medical": _valor_caja_medical()}

# Índice sobre `consecutivo` en ambas colecciones. La generación de consecutivos
# consulta por prefijo (regional+fecha) y, tras Importar Vulcano, también consulta
# el histórico. SIN este índice, al crecer el histórico a miles/millones la consulta
# se vuelve lenta (collation scan). CON índice, el regex con ancla '^' usa el índice
# (barrido por prefijo) y queda rápido sin importar el tamaño. Es idempotente.
for _col_idx in (coleccion_pedidos_medical, coleccion_historico):
    try:
        _col_idx.create_index([("consecutivo", 1)])
    except Exception as _e:
        logger.warning(f"[STARTUP] No se pudo crear/verificar índice 'consecutivo': {_e}")

# Índice sobre fusion_info.datos_originales.consecutivo (solo docs fusionados).
# Importar Vulcano resuelve consecutivos que viven dentro de los originales de una
# fusión; sin este índice esa consulta es un collscan por cada fila del Excel.
# partialFilterExpression limita el índice a documentos fusionados (más chico). Idempotente.
try:
    coleccion_pedidos_medical.create_index(
        [("fusion_info.datos_originales.consecutivo", 1)],
        name="idx_datos_originales_consecutivo",
        partialFilterExpression={"fusion_info.es_fusionada": True},
    )
except Exception as _e:
    logger.warning(f"[STARTUP] No se pudo crear/verificar índice 'datos_originales.consecutivo': {_e}")

# Mapa regional -> municipio de la bodega de origen (para guardar en el campo
# `regional` de Mongo cuando el perfil es OPERATIVO).
REGIONAL_A_ORIGEN_BODEGA = {
    "BARRANQUILLA": "JUAN MINA",
    "CALI": "YUMBO",
    "MEDELLIN": "GIRARDOTA",
}


def regional_a_origen_bodega(regional: Optional[str]) -> Optional[str]:
    """Convierte la regional al municipio de la bodega de origen.
    BARRANQUILLA->JUAN MINA, CALI->YUMBO, MEDELLIN->GIRARDOTA. Las demás se conservan."""
    if not regional:
        return regional
    r = str(regional).upper().strip()
    return REGIONAL_A_ORIGEN_BODEGA.get(r, r)


# Mapeo inverso: bodega -> nombre de la regional (para filtros que reciben la bodega).
BODEGA_A_REGIONAL = {v: k for k, v in REGIONAL_A_ORIGEN_BODEGA.items()}


def _aplicar_filtro_regional_dropdown(filtro: dict, valor: str) -> None:
    """
    Filtra por una regional elegida en un dropdown de la UI (formato bodega:
    JUAN MINA/YUMBO/GIRARDOTA/BUCARAMANGA/FUNZA). Cubre todas las formas en que
    `regional`/`centro_costo` pudo quedar guardado (bodega, nombre de regional o código
    CEDI), porque conviven docs viejos y nuevos. También acepta el nombre de regional
    directamente (CALI/BARRANQUILLA/...).
    """
    v = (valor or "").upper().strip()
    if not v:
        return
    # Normalizar a nombre de regional; _aplicar_filtro_regional_operativo arma el $or.
    regional_nombre = BODEGA_A_REGIONAL.get(v, v)
    _aplicar_filtro_regional_operativo(filtro, regional_nombre)


def _aplicar_filtro_regional_operativo(filtro: dict, centro_distribucion: str) -> None:
    """
    Agrega a `filtro` (dict de consulta Mongo) las condiciones para que un perfil
    OPERATIVO vea solo las planillas de su regional.

    Cubre las distintas formas en que la regional queda almacenada, porque
    `centro_costo` suele guardarse como 'FMC' (no como código de bodega):
      - centro_costo = código de bodega (CO05)         -> cuando Siscore sí lo trae
      - regional = nombre de bodega (YUMBO/JUAN MINA/...) -> como se guarda para OPERATIVO
      - regional = nombre de la regional (CALI)         -> si se guardó sin conversión
    """
    cd = (centro_distribucion or "").upper().strip()
    if not cd:
        return
    regional_map = {
        "BARRANQUILLA": "CO04", "CALI": "CO05", "BUCARAMANGA": "CO06",
        "FUNZA": "CO07", "MEDELLIN": "CO09",
    }
    bodega_codigo = regional_map.get(cd, "")
    bodega_nombre = regional_a_origen_bodega(cd) or cd

    condiciones = []
    if bodega_codigo:
        condiciones.append({"centro_costo": bodega_codigo})
    if bodega_nombre and bodega_nombre != cd:
        condiciones.append({"regional": bodega_nombre})
    condiciones.append({"regional": cd})

    if len(condiciones) == 1:
        filtro.update(condiciones[0])
    else:
        filtro["$or"] = condiciones


# ----------------------------------------------------------------------------
# Notificación WhatsApp: aviso al operativo de que se creó su pedido.
# Plantilla "confirmacion_pedido_creado" (Meta, es_CO), texto:
#   Hola {{1}}, te confirmamos que el pedido {{2}} fue creado exitosamente
#   para la planilla {{3}}. Ya puedes continuar con el trámite en Integrapp.
# Mapeo de variables:
#   {{1}} = nombre del operativo que montó la planilla
#   {{2}} = número de pedido (pedido_vulcano)
#   {{3}} = número de planilla
# ----------------------------------------------------------------------------
PLANTILLA_PEDIDO_CREADO_NOMBRE = "confirmacion_pedido_creado"
PLANTILLA_PEDIDO_CREADO_IDIOMA = "es_CO"

# Notificación WhatsApp: aviso a analistas cuando planilla cambia de estado CREADO a visible.
# Plantilla "notificacion_analistas_pedidos" (Meta, es_CO), texto:
#   Hola {{1}}, la planilla {{2}} ha sido creada con el consecutivo {{3}}.
#   Regional: {{4}}
#   Creado por: {{5}}
#   Fecha: {{6}}
#   Por favor tramitala en *integrApp*.
# Mapeo de variables:
#   {{1}} = nombre del analista (o "Equipo de Analistas")
#   {{2}} = número de planilla
#   {{3}} = consecutivo completo
#   {{4}} = regional
#   {{5}} = usuario que creó la planilla
#   {{6}} = fecha de creación (formato dd/MM/yyyy)
# ----------------------------------------------------------------------------
PLANTILLA_ANALISTAS_PEDIDOS_NOMBRE = "notificacion_analistas_pedidos"
PLANTILLA_ANALISTAS_PEDIDOS_IDIOMA = "es_CO"

# Notificación WhatsApp: solicitud de autorización a coordinadores/control.
# Plantilla "solicitud_autorizacion" (Meta, es_CO), texto:
#   Hola {{1}}
#   La planilla {{2}} requiere tu autorización, por favor tramitala en *integrApp*.
# Mapeo de variables:
#   {{1}} = nombre del destinatario (coordinador/control)
#   {{2}} = número de planilla o consecutivo
# ----------------------------------------------------------------------------
PLANTILLA_SOLICITUD_AUTORIZACION_NOMBRE = "solicitud_autorizacion"
PLANTILLA_SOLICITUD_AUTORIZACION_IDIOMA = "es_CO"

# Notificación WhatsApp: aviso al operativo cuando le devuelven una planilla para corrección.
# Plantilla "devolucion_planilla" (Meta, es_CO), texto sugerido:
#   Hola {{1}}, la planilla {{2}} fue devuelta para corrección: {{3}}. Revísala en integrApp.
# Mapeo de variables:
#   {{1}} = nombre del operativo que registró la planilla
#   {{2}} = número de planilla o consecutivo
#   {{3}} = motivo de la devolución (qué debe corregir)
# ⚠️ Requiere crear/aprobar la plantilla en Meta Business Manager. Mientras no exista, el envío
#    falla en silencio (solo log) y la devolución igual se completa (el motivo queda visible en la app).
# ----------------------------------------------------------------------------
PLANTILLA_DEVOLUCION_NOMBRE = "devolucion_planilla"
PLANTILLA_DEVOLUCION_IDIOMA = "es_CO"


def _normalizar_celular_co(celular: Optional[str]) -> Optional[str]:
    """Convierte un celular a formato internacional Colombia: solo dígitos con prefijo 57."""
    if not celular:
        return None
    limpio = "".join(c for c in str(celular) if c.isdigit())
    if not limpio:
        return None
    if not limpio.startswith("57"):
        limpio = "57" + limpio
    return limpio


def _notificar_pedido_creado_whatsapp(doc: dict, pedido: str):
    """
    Envía WhatsApp al operativo que registró la planilla (usuario_registro) para
    avisar que se creó el pedido. Resuelve celular y nombre en baseusuarios.
    Es a prueba de fallos: si algo falla solo queda en log (no rompe la asignación).
    """
    try:
        usuario_registro = (doc.get("usuario_registro") or "").strip()
        if not usuario_registro:
            logger.info("[NOTIF PEDIDO] Doc sin usuario_registro; no se notifica.")
            return

        usuario_doc = coleccion_baseusuarios.find_one({"usuario": usuario_registro.upper()})
        if not usuario_doc:
            logger.info(f"[NOTIF PEDIDO] Usuario '{usuario_registro}' no está en baseusuarios; no se notifica.")
            return

        celular = _normalizar_celular_co(usuario_doc.get("celular"))
        if not celular:
            logger.info(f"[NOTIF PEDIDO] Usuario '{usuario_registro}' sin celular válido; no se notifica.")
            return

        nombre = (usuario_doc.get("nombre") or usuario_registro).strip()
        planilla = doc.get("planilla") or doc.get("consecutivo") or ""

        res = enviar_template_sync(
            to=celular,
            template_name=PLANTILLA_PEDIDO_CREADO_NOMBRE,
            language_code=PLANTILLA_PEDIDO_CREADO_IDIOMA,
            body_params=[nombre, str(pedido), str(planilla)],
        )
        if res:
            logger.info(f"[NOTIF PEDIDO] WhatsApp OK -> {celular} ({nombre}) | pedido={pedido} planilla={planilla}")
        else:
            logger.warning(f"[NOTIF PEDIDO] WhatsApp NO enviado a {celular} ({nombre}) — revisar tokens o idioma de la plantilla '{PLANTILLA_PEDIDO_CREADO_NOMBRE}'.")
    except Exception as e:
        logger.error(f"[NOTIF PEDIDO] Error inesperado: {e}")


def _notificar_devolucion_operativo(doc: dict, motivo: str):
    """
    Envía WhatsApp al operativo que registró la planilla (usuario_registro) para avisar
    que le fue devuelta para corrección, junto con el motivo.

    Usa la plantilla "devolucion_planilla" (Meta, es_CO).
    Es a prueba de fallos: si algo falla solo queda en log (no rompe la devolución).

    Variables de la plantilla "devolucion_planilla":
      {{1}} = nombre del operativo
      {{2}} = número de planilla o consecutivo
      {{3}} = motivo de la devolución (truncado a 200 car. por seguridad de la plantilla)
    """
    try:
        usuario_registro = (doc.get("usuario_registro") or "").strip()
        if not usuario_registro:
            logger.info("[NOTIF DEVOLUCION] Doc sin usuario_registro; no se notifica.")
            return

        usuario_doc = coleccion_baseusuarios.find_one({"usuario": usuario_registro.upper()})
        if not usuario_doc:
            logger.info(f"[NOTIF DEVOLUCION] Usuario '{usuario_registro}' no está en baseusuarios; no se notifica.")
            return

        celular = _normalizar_celular_co(usuario_doc.get("celular"))
        if not celular:
            logger.info(f"[NOTIF DEVOLUCION] Usuario '{usuario_registro}' sin celular válido; no se notifica.")
            return

        nombre = (usuario_doc.get("nombre") or usuario_registro).strip()
        planilla = doc.get("consecutivo") or doc.get("planilla") or ""
        # Truncar el motivo: las variables de cuerpo de plantillas de Meta tienen límites.
        motivo_texto = (motivo or "")[:200]

        res = enviar_template_sync(
            to=celular,
            template_name=PLANTILLA_DEVOLUCION_NOMBRE,
            language_code=PLANTILLA_DEVOLUCION_IDIOMA,
            body_params=[nombre, str(planilla), motivo_texto],
        )
        if res:
            logger.info(f"[NOTIF DEVOLUCION] WhatsApp OK -> {celular} ({nombre}) | planilla={planilla} motivo='{motivo_texto}'")
        else:
            logger.warning(f"[NOTIF DEVOLUCION] WhatsApp NO enviado a {celular} ({nombre}) — revisar tokens o que la plantilla '{PLANTILLA_DEVOLUCION_NOMBRE}' exista y esté aprobada en Meta.")
    except Exception as e:
        logger.error(f"[NOTIF DEVOLUCION] Error inesperado: {e}")


def _notificar_analistas_cambio_estado(doc: dict, estado_anterior: str, estado_nuevo: str):
    """
    Envía WhatsApp a todos los usuarios con perfil ANALISTA para avisar que una planilla
    cambió de estado CREADO a PREAPROBADO (u otro estado visible).

    Usa la plantilla "notificacion_analistas_pedidos" (Meta, es_CO).
    Es a prueba de fallos: si algo falla solo queda en log (no rompe el cambio de estado).

    Variables de la plantilla "notificacion_analistas_pedidos":
      {{1}} = nombre del analista
      {{2}} = número de planilla
      {{3}} = consecutivo completo
      {{4}} = regional
      {{5}} = usuario que creó la planilla
      {{6}} = fecha de creación (dd/MM/yyyy)
    """
    try:
        # Solo notificar si el cambio fue de CREADO a otro estado visible
        if estado_anterior != "CREADO":
            logger.info(f"[NOTIF ANALISTAS] No se notifica: cambio de {estado_anterior} a {estado_nuevo} (no es CREADO→visible)")
            return

        logger.info(f"[NOTIF ANALISTAS] Planilla pasó de CREADO a {estado_nuevo}, notificando analistas...")

        # Buscar usuarios con perfil ANALISTA activos. Ausencia del campo `activo`
        # se trata como activo (igual que en login), por eso el $or.
        analistas = list(coleccion_baseusuarios.find({
            "perfil": "ANALISTA",
            "$or": [{"activo": True}, {"activo": {"$exists": False}}],
        }))

        if not analistas:
            logger.info("[NOTIF ANALISTAS] No hay usuarios con perfil ANALISTA en baseusuarios; no se notifica.")
            return

        planilla = doc.get("planilla") or ""
        consecutivo = doc.get("consecutivo") or planilla
        estado_legible = estado_nuevo.replace("_", " ")
        regional = doc.get("regional") or doc.get("centro_distribucion") or "N/A"
        usuario_registro = doc.get("usuario_registro") or "N/A"

        # Formatear fecha actual para la notificación
        from datetime import datetime
        fecha_actual = datetime.now().strftime("%d/%m/%Y")

        notificaciones_enviadas = 0
        errores = 0

        for analista in analistas:
            try:
                celular = _normalizar_celular_co(analista.get("celular"))
                if not celular:
                    logger.info(f"[NOTIF ANALISTAS] Analista {analista.get('usuario')} sin celular válido; se saltea.")
                    continue

                # Obtener nombre del analista
                nombre_analista = (analista.get("nombre") or analista.get("usuario") or "Analista").strip()

                # Usar la nueva plantilla específica para analistas
                # {{1}} = nombre analista, {{2}} = planilla, {{3}} = consecutivo
                # {{4}} = regional, {{5}} = usuario registro, {{6}} = fecha
                res = enviar_template_sync(
                    to=celular,
                    template_name=PLANTILLA_ANALISTAS_PEDIDOS_NOMBRE,
                    language_code=PLANTILLA_ANALISTAS_PEDIDOS_IDIOMA,
                    body_params=[
                        nombre_analista,
                        str(planilla),
                        str(consecutivo),
                        regional,
                        usuario_registro,
                        fecha_actual
                    ],
                )

                if res:
                    notificaciones_enviadas += 1
                    logger.info(f"[NOTIF ANALISTAS] WhatsApp OK -> {celular} ({nombre_analista}) | planilla={consecutivo} estado={estado_legible}")
                else:
                    logger.warning(f"[NOTIF ANALISTAS] WhatsApp NO enviado a {celular} ({nombre_analista})")
                    errores += 1

            except Exception as e:
                logger.error(f"[NOTIF ANALISTAS] Error al notificar a {analista.get('usuario')}: {e}")
                errores += 1

        logger.info(f"[NOTIF ANALISTAS] Resumen: {notificaciones_enviadas} enviadas, {errores} errores, {len(analistas)} analistas totales")

    except Exception as e:
        logger.error(f"[NOTIF ANALISTAS] Error en la función principal: {e}")


def _notificar_solicitud_autorizacion(doc: dict, estado_nuevo: str):
    """
    Envía WhatsApp a los perfiles correspondientes (COORDINADOR o CONTROL) cuando una planilla
    requiere su autorización después de pasar de CREADO a estados que requieren aprobación.

    Lógica de notificación:
    - Si estado_nuevo == "REQUIERE_APROBACION_COORDINADOR" → notificar solo a COORDINADOR
    - Si estado_nuevo == "REQUIERE_APROBACION_CONTROL" → notificar solo a CONTROL

    Usa la plantilla "solicitud_autorizacion" (Meta, es_CO).
    Es a prueba de fallos: si algo falla solo queda en log (no rompe el cambio de estado).

    Variables de la plantilla "solicitud_autorizacion":
      {{1}} = nombre del destinatario (coordinador/control)
      {{2}} = número de planilla o consecutivo
    """
    try:
        # Determinar perfil objetivo según el estado
        if estado_nuevo == "REQUIERE_APROBACION_COORDINADOR":
            perfil_objetivo = "COORDINADOR"
            logger.info(f"[NOTIF AUTORIZACIÓN] Planilla requiere aprobación COORDINADOR, notificando...")
        elif estado_nuevo == "REQUIERE_APROBACION_CONTROL":
            perfil_objetivo = "CONTROL"
            logger.info(f"[NOTIF AUTORIZACIÓN] Planilla requiere aprobación CONTROL, notificando...")
        else:
            logger.info(f"[NOTIF AUTORIZACIÓN] No se notifica: estado {estado_nuevo} no requiere autorización específica")
            return

        # Buscar usuarios con el perfil objetivo activos. Ausencia del campo
        # `activo` se trata como activo (igual que en login), por eso el $or.
        usuarios_perfil = list(coleccion_baseusuarios.find({
            "perfil": perfil_objetivo,
            "$or": [{"activo": True}, {"activo": {"$exists": False}}],
        }))

        if not usuarios_perfil:
            logger.info(f"[NOTIF AUTORIZACIÓN] No hay usuarios con perfil {perfil_objetivo} en baseusuarios; no se notifica.")
            return

        planilla = doc.get("planilla") or ""
        consecutivo = doc.get("consecutivo") or planilla

        notificaciones_enviadas = 0
        errores = 0

        for usuario in usuarios_perfil:
            try:
                celular = _normalizar_celular_co(usuario.get("celular"))
                if not celular:
                    logger.info(f"[NOTIF AUTORIZACIÓN] {perfil_objetivo} {usuario.get('usuario')} sin celular válido; se saltea.")
                    continue

                # Obtener nombre del usuario
                nombre_usuario = (usuario.get("nombre") or usuario.get("usuario") or "Usuario").strip()

                # Usar la plantilla de solicitud de autorización
                # {{1}} = nombre usuario, {{2}} = planilla/consecutivo
                res = enviar_template_sync(
                    to=celular,
                    template_name=PLANTILLA_SOLICITUD_AUTORIZACION_NOMBRE,
                    language_code=PLANTILLA_SOLICITUD_AUTORIZACION_IDIOMA,
                    body_params=[nombre_usuario, str(consecutivo)],
                )

                if res:
                    notificaciones_enviadas += 1
                    logger.info(f"[NOTIF AUTORIZACIÓN] WhatsApp OK -> {celular} ({nombre_usuario}) | planilla={consecutivo} perfil={perfil_objetivo}")
                else:
                    logger.warning(f"[NOTIF AUTORIZACIÓN] WhatsApp NO enviado a {celular} ({nombre_usuario})")
                    errores += 1

            except Exception as e:
                logger.error(f"[NOTIF AUTORIZACIÓN] Error al notificar a {usuario.get('usuario')}: {e}")
                errores += 1

        logger.info(f"[NOTIF AUTORIZACIÓN] Resumen: {notificaciones_enviadas} enviadas, {errores} errores, {len(usuarios_perfil)} {perfil_objetivo} totales")

    except Exception as e:
        logger.error(f"[NOTIF AUTORIZACIÓN] Error en la función principal: {e}")


# NIT por nombre de cliente para el Excel de autorizados (campo "Cliente").
CLIENTE_A_NIT = {
    "FRESENIUS MEDICAL CARE": "901689684",
    "FRESENIUS KABI": "900402080",
    "DAVITA": "830007355",
    "CONGRUPO": "800146643",
}

# Configuración WS Siscore V3 (misma que en pedidos_v3)
SISCORE_V3_ENDPOINT = "https://integra-wms.appsiscore.com/app/ws/informe_v3.php"
SISCORE_V3_TOKEN = "n0ML0cFGhJwtq4lsAeUcMzrqkn94gX4TDaPuFbbXpoA"


class ConsultaPlanillasRequest(BaseModel):
    planillas: List[str]
    fecha_inicio: str
    fecha_fin: str
    perfil: Optional[str] = None
    centro_distribucion: Optional[str] = None


class VerificarFusionadasRequest(BaseModel):
    """Modelo para verificar planillas fusionadas (no requiere fechas)"""
    planillas: List[str]
    perfil: Optional[str] = None
    centro_distribucion: Optional[str] = None


class GuardarSolicitudRequest(BaseModel):
    usuario: str
    perfil: str
    centro_distribucion: str
    planilla: str
    piezas: int
    peso_real: float
    ruta: str
    codigos_pedido: str
    cantidad_pedidos: int
    cliente_origen: str
    municipio_destino: str
    departamento_destino: str
    regional: Optional[str] = None
    tarifa_calculada: float
    tipo_vehiculo: str
    total_solicitado: float
    tarifa_base: Optional[float] = None
    requiere_descargue: str = "NO"
    punto_adicional: bool = False
    desvio: bool = False
    aforo: Optional[float] = None
    placa: Optional[str] = None
    tipo_veh_sicetac: Optional[str] = None
    solicitud_id: Optional[str] = None


class ActualizarSolicitudRequest(BaseModel):
    usuario: str
    perfil: str
    centro_distribucion: str
    planilla: str
    piezas: int
    peso_real: float
    ruta: str
    codigos_pedido: str
    cantidad_pedidos: int
    cliente_origen: str
    municipio_destino: str
    departamento_destino: str
    regional: Optional[str] = None
    tarifa_calculada: float
    tipo_vehiculo: str
    total_solicitado: float
    tarifa_base: Optional[float] = None
    requiere_descargue: str = "NO"
    punto_adicional: bool = False
    desvio: bool = False
    aforo: Optional[float] = None
    placa: Optional[str] = None
    tipo_veh_sicetac: Optional[str] = None
    solicitud_id: str


class EnviarTramiteRequest(BaseModel):
    solicitud_id: str
    usuario: str


class ActualizarPlanillaPedidosRequest(BaseModel):
    """Modelo para actualizar una planilla en pedidos_medical"""
    planilla: str
    tarifa_base: Optional[float] = None
    tarifa_calculada: Optional[float] = None
    requiere_descargue: Optional[float] = 0  # Valor numérico del descargue
    punto_adicional: Optional[float] = 0     # Valor numérico del punto adicional
    desvio: Optional[float] = 0              # Valor numérico del desvío
    aforo: Optional[float] = None            # Valor numérico del aforo
    placa: Optional[str] = None
    tipo_veh_sicetac: Optional[str] = None
    peso_sicetac: Optional[float] = None  # Peso operacional editable (default = peso_real); se usa para trámites
    ruta: Optional[str] = None  # Ruta asignada/editada manualmente
    total_solicitado: float
    causal: Optional[str] = None
    estado: Optional[str] = None  # 'PREAPROBADO', 'REQUIERE_APROBACION_COORDINADOR', 'REQUIERE_APROBACION_CONTROL' o 'APROBADO'
    aprobado_por: Optional[str] = None
    fecha_aprobacion: Optional[str] = None
    municipio_destino: Optional[str] = None  # Municipio principal elegido manualmente
    departamento_destino: Optional[str] = None  # Departamento del municipio principal (derivado de divipolas)
    ahorro: Optional[float] = None  # Ahorro operativo generado (máx. $5.000.000)
    observacion: Optional[str] = None  # Observación textual que explica el ahorro
    observacion_causal: Optional[str] = None  # Texto libre que explica/amplía la causal elegida (máx. 1000 chars)
    usuario_modificacion: str  # Usuario que está editando (trazabilidad)


class ActualizarEstadoPlanillaRequest(BaseModel):
    """Modelo para actualizar el estado de aprobación de una planilla"""
    planilla: str
    estado: str  # 'CREADO', 'PREAPROBADO', 'REQUIERE_APROBACION_COORDINADOR', 'REQUIERE_APROBACION_CONTROL' o 'APROBADO'
    aprobado_por: str  # Usuario que aprueba o que devuelve
    motivo_devolucion: Optional[str] = None  # Motivo cuando se devuelve a CREADO (rechazo de coordinador/control)
    # Observación opcional que acompaña la aprobación (la ve todo el mundo en trazabilidad)
    observacion_aprobacion: Optional[str] = None


# ============= ENDPOINT IMPORTAR VULCANO =============

def _procesar_pedido_vulcano(consecutivo: str, pedido: str, usuario: Optional[str] = None,
                             requiere_aprobado: bool = False) -> dict:
    """
    Asigna un pedido Vulcano a un consecutivo, con la MISMA cascada de fusiones que
    históricamente vivía dentro del loop de 'importar-vulcano'. No lanza HTTPException:
    devuelve un dict para que 'importar-vulcano' (masivo) y 'asignar-pedido-manual'
    (unitario) lo interpreten cada uno a su manera.

    Devuelve {'tipo': ...} donde tipo es:
      - 'normal'           : doc no fusionado → pedido en raíz y movido al histórico.
      - 'fusion_parcial'   : original de una fusión; la fusión sigue activa (faltan pedidos).
      - 'fusion_completa'  : original que completó la fusión → concatenada y movida al histórico.
      - 'no_encontrado'    : el consecutivo no existe (ni raíz ni original embebido).
      - 'no_aprobado'      : solo cuando requiere_aprobado=True y el doc no está APROBADO.
    """
    # 1) Doc por consecutivo raíz (planilla normal, carro dividido o la fusión raíz).
    doc = coleccion_pedidos_medical.find_one({"consecutivo": consecutivo})
    es_no_fusion = bool(doc) and not (doc.get("fusion_info") or {}).get("es_fusionada")

    # 2) Si no es un doc no-fusionado, buscar dentro de los originales de una fusión.
    doc_fusion = None
    if not es_no_fusion:
        doc_fusion = coleccion_pedidos_medical.find_one({
            "fusion_info.es_fusionada": True,
            "fusion_info.datos_originales.consecutivo": consecutivo,
        })

    # Validación de estado (solo la pide el flujo manual).
    doc_estado = (doc_fusion or doc or {}).get("estado")
    if requiere_aprobado and doc_estado != "APROBADO":
        return {"tipo": "no_aprobado", "consecutivo": consecutivo, "estado": doc_estado}

    if doc_fusion:
        originales = doc_fusion.get("fusion_info", {}).get("datos_originales", []) or []
        idx = next((i for i, o in enumerate(originales) if o.get("consecutivo") == consecutivo), None)
        if idx is None:
            return {"tipo": "no_encontrado", "consecutivo": consecutivo}

        # Asignación atómica al original (idempotente: sobreescribe, no duplica).
        coleccion_pedidos_medical.update_one(
            {"_id": doc_fusion["_id"], "fusion_info.datos_originales.consecutivo": consecutivo},
            {"$set": {
                "fusion_info.datos_originales.$[elem].pedido_vulcano": pedido,
                "fusion_info.datos_originales.$[elem].fecha_pedido_vulcano": datetime.now(),
            }},
            array_filters=[{"elem.consecutivo": consecutivo}],
        )

        doc_actualizado = coleccion_pedidos_medical.find_one({"_id": doc_fusion["_id"]})
        if doc_actualizado is None:
            # Race condition: la fusión ya no existe (procesada por otro lado).
            return {"tipo": "fusion_parcial", "consecutivo": consecutivo, "pedido": pedido,
                    "fusion_id": str(doc_fusion["_id"]), "fusion_consecutivo": doc_fusion.get("consecutivo"),
                    "faltantes": None}

        originales_act = doc_actualizado.get("fusion_info", {}).get("datos_originales", []) or []
        faltantes = [o.get("consecutivo") for o in originales_act
                     if not (o.get("pedido_vulcano") or "").strip()]
        todos_con_pedido = bool(originales_act) and not faltantes

        if not todos_con_pedido:
            return {"tipo": "fusion_parcial", "consecutivo": consecutivo, "pedido": pedido,
                    "fusion_id": str(doc_actualizado["_id"]),
                    "fusion_consecutivo": doc_actualizado.get("consecutivo"),
                    "faltantes": len(faltantes)}

        # Fusión completa: concatenar los pedidos en el raíz y mover al histórico.
        pedidos_fusion = [
            (o.get("pedido_vulcano") or "").strip()
            for o in originales_act
            if (o.get("pedido_vulcano") or "").strip()
        ]
        doc_actualizado["pedido_vulcano"] = ", ".join(pedidos_fusion)
        doc_actualizado["fecha_movimiento_historico"] = datetime.now()
        # La fusión queda a nombre de quien asignó el ÚLTIMO original (quien la
        # cierra), para el indicador de pedidos por analista.
        if usuario:
            doc_actualizado["usuario_pedido_vulcano"] = usuario
        coleccion_historico.insert_one(doc_actualizado)
        coleccion_pedidos_medical.delete_one({"_id": doc_actualizado["_id"]})

        usuario_registro_fusion = (doc_actualizado.get("usuario_registro") or "").strip()
        for o in originales_act:
            _notificar_pedido_creado_whatsapp(
                {
                    "usuario_registro": usuario_registro_fusion,
                    "planilla": o.get("planilla"),
                    "consecutivo": o.get("consecutivo"),
                },
                o.get("pedido_vulcano"),
            )

        return {"tipo": "fusion_completa", "consecutivo": consecutivo, "pedido": pedido,
                "fusion_id": str(doc_actualizado["_id"]),
                "fusion_consecutivo": doc_actualizado.get("consecutivo"),
                "planilla": doc_actualizado.get("planilla")}

    if doc:
        # Doc no-fusionado: flujo histórico (delete-first idempotente).
        doc["pedido_vulcano"] = pedido
        doc["fecha_movimiento_historico"] = datetime.now()
        if usuario:
            doc["usuario_pedido_vulcano"] = usuario
        coleccion_historico.delete_one({"_id": doc["_id"]})
        coleccion_historico.insert_one(doc)
        coleccion_pedidos_medical.delete_one({"_id": doc["_id"]})
        _notificar_pedido_creado_whatsapp(doc, pedido)
        return {"tipo": "normal", "consecutivo": consecutivo, "pedido": pedido,
                "planilla": doc.get("planilla")}

    return {"tipo": "no_encontrado", "consecutivo": consecutivo}


@router.post("/importar-vulcano")
async def importar_vulcano(archivo: UploadFile = File(...), usuario: Optional[str] = Form(None)):
    """
    Importa pedidos Vulcano desde un Excel con columnas CONSECUTIVO y PEDIDO.
    Busca planillas en pedidos_medical por consecutivo, agrega pedido_vulcano,
    mueve el documento a pedidos_medical_historico y lo elimina de pedidos_medical.
    Solo accesible para ADMIN y ANALISTA (validar en frontend).
    ``usuario`` (opcional) es quien importa: se registra en usuario_pedido_vulcano
    para el indicador de pedidos por analista.
    """
    try:
        logger.info(f"=== IMPORTAR VULCANO ===")
        logger.info(f"Archivo recibido: {archivo.filename}")
        logger.info(f"Usuario: {usuario}")

        nombre_archivo = archivo.filename.lower()

        if nombre_archivo.endswith(('.xlsx', '.xls')):
            df = pd.read_excel(
                archivo.file,
                engine='openpyxl' if nombre_archivo.endswith('.xlsx') else 'xlrd',
                dtype=str
            )
        else:
            raise HTTPException(status_code=400, detail="Solo se aceptan archivos Excel (.xlsx, .xls)")

        logger.info(f"Filas leídas: {len(df)}")

        # Normalizar columnas
        df.columns = [col.strip().upper().replace(" ", "_") for col in df.columns]
        logger.info(f"Columnas normalizadas: {list(df.columns)}")

        # Mapear columnas alternativas
        if "NO._PEDIDO" in df.columns and "PEDIDO" not in df.columns:
            df.rename(columns={"NO._PEDIDO": "PEDIDO"}, inplace=True)
        if "NUMERO_PEDIDO" in df.columns and "PEDIDO" not in df.columns:
            df.rename(columns={"NUMERO_PEDIDO": "PEDIDO"}, inplace=True)
        if "CONSECUTIVO_INTEGRAPP" in df.columns and "CONSECUTIVO" not in df.columns:
            df.rename(columns={"CONSECUTIVO_INTEGRAPP": "CONSECUTIVO"}, inplace=True)

        # Validar columnas requeridas
        columnas_requeridas = {"CONSECUTIVO", "PEDIDO"}
        if not columnas_requeridas.issubset(df.columns):
            faltantes = columnas_requeridas - set(df.columns)
            raise HTTPException(
                status_code=400,
                detail=f"El archivo debe tener las columnas: CONSECUTIVO (o consecutivo_integrapp) y PEDIDO (o No. Pedido / numero_pedido). Faltan: {', '.join(sorted(faltantes))}"
            )

        # Limpiar datos
        df["CONSECUTIVO"] = df["CONSECUTIVO"].astype(str).str.strip()
        df["PEDIDO"] = df["PEDIDO"].astype(str).str.strip()

        exitosos = 0
        no_encontrados = 0
        errores = 0
        detalles_no_encontrados = []
        # Soporte para fusiones: un pedido puede corresponder a una planilla original
        # embebida en fusion_info.datos_originales. La fusión pasa al histórico SOLO
        # cuando TODOS sus originales tienen pedido_vulcano.
        asignados_parciales = 0    # pedidos guardados en originales cuya fusión sigue activa
        fusiones_movidas = 0       # fusiones que pasaron al histórico
        parciales_por_fusion = {}  # {fusion_id: n} para descontar al completar una fusión

        for _, row in df.iterrows():
            consecutivo = row["CONSECUTIVO"]
            pedido = row["PEDIDO"]

            if not consecutivo or consecutivo == 'nan' or consecutivo == '':
                continue

            try:
                r = _procesar_pedido_vulcano(consecutivo, pedido, usuario=usuario)
                tipo = r.get("tipo")

                if tipo == "normal":
                    exitosos += 1
                    logger.info(f"Planilla movida a historico: consecutivo={consecutivo}, pedido_vulcano={pedido}")
                elif tipo == "fusion_completa":
                    exitosos += 1
                    fusiones_movidas += 1
                    # Estos parciales ya completaron su fusión: dejar de contarlos como pendientes.
                    asignados_parciales -= parciales_por_fusion.pop(str(r.get("fusion_id")), 0)
                    logger.info(
                        f"[VULCANO-FUSION] Fusión {r.get('fusion_consecutivo')} completada → histórico"
                    )
                elif tipo == "fusion_parcial":
                    exitosos += 1
                    asignados_parciales += 1
                    fid = str(r.get("fusion_id"))
                    parciales_por_fusion[fid] = parciales_por_fusion.get(fid, 0) + 1
                    logger.info(
                        f"[VULCANO-FUSION] Pedido {pedido} asignado al original {consecutivo} "
                        f"(fusión {r.get('fusion_consecutivo')}) — pendiente completar (faltan {r.get('faltantes')})"
                    )
                else:  # no_encontrado
                    no_encontrados += 1
                    detalles_no_encontrados.append(consecutivo)
                    logger.warning(f"Consecutivo no encontrado: {consecutivo}")
                    continue

            except Exception as e:
                errores += 1
                logger.error(f"Error procesando consecutivo {consecutivo}: {str(e)}")

        logger.info(
            f"Importación Vulcano finalizada: {exitosos} exitosos ({asignados_parciales} parciales), "
            f"{fusiones_movidas} fusiones movidas, {no_encontrados} no encontrados, {errores} errores"
        )

        resultado = {
            "mensaje": f"Importación completada. {exitosos} pedido(s) asignado(s), {fusiones_movidas} fusión(es) movida(s) a histórico.",
            "exitosos": exitosos,
            "asignados_parciales": asignados_parciales,
            "fusiones_movidas": fusiones_movidas,
            "no_encontrados": no_encontrados,
            "errores": errores,
        }

        if detalles_no_encontrados:
            resultado["consecutivos_no_encontrados"] = detalles_no_encontrados[:20]

        return resultado

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error al importar Vulcano: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Error al procesar el archivo: {str(e)}")


class AsignarPedidoManualRequest(BaseModel):
    consecutivo: str
    pedido: str
    usuario: Optional[str] = None


@router.post("/asignar-pedido-manual")
async def asignar_pedido_manual(request: AsignarPedidoManualRequest):
    """
    Asigna manualmente el número de pedido Vulcano a una planilla (por consecutivo).
    Replica exactamente lo que hace 'importar-vulcano' para una sola fila:
    agrega pedido_vulcano, mueve el documento a pedidos_medical_historico y lo
    elimina de pedidos_medical. Pensado para el botón por planilla (ADMIN/ANALISTA).
    """
    try:
        consecutivo = (request.consecutivo or "").strip()
        pedido = (request.pedido or "").strip()

        if not consecutivo or not pedido:
            raise HTTPException(status_code=400, detail="consecutivo y pedido son obligatorios")

        logger.info(f"=== ASIGNAR PEDIDO MANUAL === consecutivo={consecutivo}, pedido={pedido}, usuario={request.usuario}")

        # Cascada de fusiones compartida con 'importar-vulcano'.
        r = _procesar_pedido_vulcano(consecutivo, pedido, usuario=request.usuario, requiere_aprobado=True)
        tipo = r.get("tipo")

        if tipo == "no_encontrado":
            raise HTTPException(status_code=404, detail=f"No se encontró planilla con consecutivo {consecutivo}")
        if tipo == "no_aprobado":
            raise HTTPException(
                status_code=400,
                detail=f"La planilla con consecutivo {consecutivo} no está APROBADA (estado actual: {r.get('estado')}). Solo se puede asignar el pedido a planillas aprobadas."
            )

        logger.info(f"Pedido manual asignado: consecutivo={consecutivo}, pedido_vulcano={pedido}, tipo={tipo}")

        if tipo == "fusion_parcial":
            return {
                "mensaje": f"Pedido {pedido} asignado al original {consecutivo}. La fusión {r.get('fusion_consecutivo')} queda pendiente: faltan {r.get('faltantes')} pedido(s).",
                "exitoso": True,
                "consecutivo": consecutivo,
                "pedido": pedido,
                "tipo": "fusion_parcial",
                "faltantes": r.get("faltantes"),
            }

        return {
            "mensaje": f"Pedido {pedido} asignado a consecutivo {consecutivo} y movido a histórico.",
            "exitoso": True,
            "consecutivo": consecutivo,
            "pedido": pedido,
            "planilla": r.get("planilla"),
            "tipo": tipo,
        }

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error al asignar pedido manual: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Error al asignar pedido: {str(e)}")


class RetrocederASolicitudRequest(BaseModel):
    """Modelo para devolver una planilla del histórico a SolicitudVehiculos."""
    planilla: str
    usuario: Optional[str] = None  # Para trazabilidad
    motivo: Optional[str] = None   # Razón del retroceso


@router.post("/retroceder-a-solicitud")
async def retroceder_a_solicitud(request: RetrocederASolicitudRequest):
    """
    Operación inversa de 'importar-vulcano' / 'asignar-pedido-manual':
    devuelve una planilla de pedidos_medical_historico a pedidos_medical para que
    reaparezca en SolicitudVehiculos. Quita el pedido_vulcano y la fecha de
    movimiento, y deja el estado en APROBADO (lista para reasignar el pedido).
    Solo ADMIN y ANALISTA (validar en frontend).
    """
    try:
        planilla = (request.planilla or "").strip()
        if not planilla:
            raise HTTPException(status_code=400, detail="planilla es obligatoria")

        # VISUALIZADOR es un perfil de solo lectura: no puede retroceder planillas
        if request.usuario:
            usuario_doc = coleccion_baseusuarios.find_one({"usuario": request.usuario.upper().strip()})
            if usuario_doc and (usuario_doc.get("perfil") or "").upper() == "VISUALIZADOR":
                raise HTTPException(status_code=403, detail="El perfil VISUALIZADOR es de solo lectura")

        logger.info(
            f"=== RETROCEDER A SOLICITUD === planilla={planilla}, "
            f"usuario={request.usuario}, motivo={request.motivo}"
        )

        # 1. Buscar en el histórico por planilla.
        doc = coleccion_historico.find_one({"planilla": planilla})
        if not doc:
            raise HTTPException(
                status_code=404,
                detail=f"No se encontró la planilla {planilla} en el histórico"
            )

        # 2. Anti-duplicado: si ya existe en pedidos_medical, abortar.
        existente = coleccion_pedidos_medical.find_one({
            "$or": [
                {"_id": doc["_id"]},
                {"consecutivo": doc.get("consecutivo")},
                {"planilla": doc.get("planilla")},
            ]
        })
        if existente:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"La planilla {planilla} ya existe en SolicitudVehiculos "
                    f"(pedidos_medical). No se puede retroceder para evitar duplicados."
                )
            )

        # 3. Trazabilidad del retroceso en historial_cambios.
        pedido_vulcano_previo = doc.get("pedido_vulcano")
        fecha_actual = datetime.now()
        historial_cambios = doc.get("historial_cambios", []) or []
        historial_cambios.append({
            "fecha": fecha_actual,
            "usuario": request.usuario,
            "accion": "retroceso_historico",
            "campos_modificados": [
                {"campo": "pedido_vulcano", "valor_anterior": pedido_vulcano_previo, "valor_nuevo": None},
                {"campo": "fecha_movimiento_historico", "valor_anterior": doc.get("fecha_movimiento_historico"), "valor_nuevo": None},
                {"campo": "estado", "valor_anterior": doc.get("estado"), "valor_nuevo": "APROBADO"},
            ],
            "motivo": request.motivo,
        })

        # 4. Limpiar campos del movimiento al histórico y dejar APROBADO.
        doc["estado"] = "APROBADO"
        doc["fecha_aprobacion"] = fecha_actual
        doc["fecha_modificacion"] = fecha_actual
        if request.usuario:
            doc["usuario_modificacion"] = request.usuario
        doc["historial_cambios"] = historial_cambios

        doc.pop("pedido_vulcano", None)
        doc.pop("fecha_movimiento_historico", None)
        doc.pop("usuario_pedido_vulcano", None)

        # En fusiones, limpiar también los pedidos embebidos en cada original.
        fusion_info = doc.get("fusion_info") or {}
        if fusion_info.get("es_fusionada") and fusion_info.get("datos_originales"):
            for original in fusion_info["datos_originales"]:
                original.pop("pedido_vulcano", None)
                original.pop("fecha_pedido_vulcano", None)

        # 5. Mover: delete-first idempotente + insert en activo + delete del histórico.
        coleccion_pedidos_medical.delete_one({"_id": doc["_id"]})
        coleccion_pedidos_medical.insert_one(doc)
        coleccion_historico.delete_one({"_id": doc["_id"]})

        logger.info(
            f"Planilla retrocedida del histórico a SolicitudVehiculos: "
            f"planilla={planilla}, consecutivo={doc.get('consecutivo')}, "
            f"pedido_vulcano_previo={pedido_vulcano_previo}"
        )

        return {
            "mensaje": (
                f"Planilla {planilla} devuelta a SolicitudVehiculos "
                f"(estado APROBADO, sin pedido Vulcano)."
            ),
            "exitoso": True,
            "planilla": planilla,
            "consecutivo": doc.get("consecutivo"),
            "pedido_vulcano_previo": pedido_vulcano_previo,
        }

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error al retroceder planilla del histórico: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Error al retroceder la planilla: {str(e)}")


class AnularPlanillaRequest(BaseModel):
    """Modelo para anular una planilla del histórico y moverla a pedidos_anulados."""
    planilla: str
    usuario: Optional[str] = None  # quién anula (trazabilidad)
    causal: str                    # motivo de la anulación (obligatorio)


@router.post("/anular-planilla")
async def anular_planilla(request: AnularPlanillaRequest):
    """
    Anula una planilla de pedidos_medical_historico: la mueve a la colección
    pedidos_anulados conservando TODA la información original, y registra el
    causal, el usuario que anula y la fecha. Operación definitiva (no vuelve
    al flujo operativo). Solo ADMIN (validar en frontend).
    """
    try:
        planilla = (request.planilla or "").strip()
        causal = (request.causal or "").strip()
        if not planilla:
            raise HTTPException(status_code=400, detail="planilla es obligatoria")
        if not causal:
            raise HTTPException(status_code=400, detail="causal es obligatorio")

        # VISUALIZADOR es un perfil de solo lectura: no puede anular planillas
        if request.usuario:
            usuario_doc = coleccion_baseusuarios.find_one({"usuario": request.usuario.upper().strip()})
            if usuario_doc and (usuario_doc.get("perfil") or "").upper() == "VISUALIZADOR":
                raise HTTPException(status_code=403, detail="El perfil VISUALIZADOR es de solo lectura")

        logger.info(
            f"=== ANULAR PLANILLA === planilla={planilla}, "
            f"usuario={request.usuario}, causal={causal}"
        )

        # 1. Buscar en el histórico por planilla.
        doc = coleccion_historico.find_one({"planilla": planilla})
        if not doc:
            raise HTTPException(
                status_code=404,
                detail=f"No se encontró la planilla {planilla} en el histórico"
            )

        # 2. Anti-duplicado: si ya existe en pedidos_anulados, abortar.
        ya_anulada = coleccion_anulados.find_one({
            "$or": [
                {"_id": doc["_id"]},
                {"consecutivo": doc.get("consecutivo")},
                {"planilla": doc.get("planilla")},
            ]
        })
        if ya_anulada:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"La planilla {planilla} ya está anulada "
                    f"(en pedidos_anulados). No se puede anular dos veces."
                )
            )

        # 3. Trazabilidad de la anulación en historial_cambios.
        estado_previo = doc.get("estado")
        fecha_actual = datetime.now()
        historial_cambios = doc.get("historial_cambios", []) or []
        historial_cambios.append({
            "fecha": fecha_actual,
            "usuario": request.usuario,
            "accion": "anulacion",
            "campos_modificados": [
                {"campo": "estado", "valor_anterior": estado_previo, "valor_nuevo": "ANULADO"},
            ],
            "causal": causal,
        })

        # 4. Agregar campos de anulación sin tocar el resto del documento
        #    (se conserva fusion_info, pedido_vulcano, valores, recargos, etc.).
        doc["estado"] = "ANULADO"
        doc["causal_anulacion"] = causal
        doc["anulado_por"] = request.usuario
        doc["fecha_anulacion"] = fecha_actual
        doc["fecha_modificacion"] = fecha_actual
        if request.usuario:
            doc["usuario_modificacion"] = request.usuario
        doc["historial_cambios"] = historial_cambios

        # 5. Mover: delete-first idempotente + insert en anulados + delete del histórico.
        coleccion_anulados.delete_one({"_id": doc["_id"]})
        coleccion_anulados.insert_one(doc)
        coleccion_historico.delete_one({"_id": doc["_id"]})

        logger.info(
            f"Planilla anulada y movida a pedidos_anulados: "
            f"planilla={planilla}, consecutivo={doc.get('consecutivo')}, "
            f"estado_previo={estado_previo}, usuario={request.usuario}"
        )

        return {
            "mensaje": (
                f"Planilla {planilla} anulada y movida a Pedidos Anulados."
            ),
            "exitoso": True,
            "planilla": planilla,
            "consecutivo": doc.get("consecutivo"),
            "causal": causal,
        }

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error al anular planilla del histórico: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Error al anular la planilla: {str(e)}")


# Modelos para gestión de causales
class CausalRequest(BaseModel):
    """Modelo para crear/actualizar una causal"""
    nombre: str
    activo: bool = True


class CausalResponse(BaseModel):
    """Modelo de respuesta para causales"""
    _id: str
    nombre: str
    activo: bool
    fecha_creacion: Optional[datetime] = None


class ConsultarTarifaRequest(BaseModel):
    centro_costo: str
    ruta: str
    peso_real: float
    tipo_vehiculo: Optional[str] = None  # Si viene, la tarifa se busca por este tipo (p.ej. tipo_veh_sicetac);
                                         # si no, se deriva del peso (comportamiento histórico).


class GuardarBusquedaRequest(BaseModel):
    usuario: str
    perfil: str
    centro_distribucion: str
    planillas_buscadas: List[str]
    resultados_consolidados: List[dict]
    fecha_inicio: str
    fecha_fin: str
    planillas_a_eliminar: Optional[List[str]] = None  # Planillas a eliminar (para fusión)


def _numero_de_consecutivo(cons: str) -> Optional[int]:
    """Extrae la parte numérica de un consecutivo con formato REGIONAL-FECHA-N[L].
    Ej: 'FUNZA-20260701-1' -> 1 ; 'FUNZA-20260701-2B' -> 2. None si no parsea."""
    if not cons:
        return None
    parts = cons.split("-")
    if len(parts) < 3:
        return None
    numero_letra = parts[2]
    for i, char in enumerate(numero_letra):
        if char.isalpha():
            return int(numero_letra[:i]) if i > 0 else None
    return int(numero_letra) if numero_letra.isdigit() else None


def _generar_consecutivo(regional: str, fecha: datetime, es_fusion: bool = False, num_fusion: int = 1, fusion_id: Optional[str] = None, numeros_planillas_a_fusionar: Optional[List[int]] = None) -> dict:
    """
    Genera consecutivos únicos para planillas.

    Args:
        regional: Nombre de la regional (ej: "FUNZA")
        fecha: Fecha de la consulta
        es_fusion: Si es una fusión de planillas
        num_fusion: Número de planillas en la fusión
        fusion_id: ID del grupo de fusión (para reutilizar huecos)

    Returns:
        Dict con los consecutivos generados:
        - Para planilla individual: {"consecutivo": "FUNZA-20260527-1", "consecutivo_base": "FUNZA-20260527-1", "numero": 1, "letra": None}
        - Para fusión: [{"consecutivo": "FUNZA-20260527-1A", ...}, {"consecutivo": "FUNZA-20260527-1B", ...}]
    """
    fecha_str = fecha.strftime("%Y%m%d")
    prefijo = f"{regional}-{fecha_str}"

    # Buscar todos los consecutivos existentes para esta regional y fecha
    # EXCLUYENDO planillas fusionadas (marcadas como fusionada: true).
    # IMPORTANTE: se consulta TAMBIÉN el histórico (pedidos_medical_historico), porque
    # "Importar Vulcano" mueve las planillas allí y las borra de pedidos_medical.
    # Si no se considerara el histórico, al volver a cargar planillas el mismo día se
    # reutilizarían consecutivos ya usados (colisión).
    regex_pattern = f"^{prefijo}-\\d+[A-Z]?$"
    _query = {"consecutivo": {"$regex": regex_pattern}, "fusionada": {"$ne": True}}
    _projection = {"consecutivo": 1, "consecutivo_base": 1, "numero_consecutivo": 1, "letra_consecutivo": 1}
    existentes = list(coleccion_pedidos_medical.find(_query, _projection)) \
        + list(coleccion_historico.find(_query, _projection))

    # Extraer números y letras usadas
    numeros_usados = set()
    fusiones_activas = {}  # {numero_base: [letras_usadas]}

    for doc in existentes:
        cons = doc.get("consecutivo", "")
        if not cons:
            continue

        # Intentar obtener numero y letra directamente de los campos
        numero = doc.get("numero_consecutivo")
        letra = doc.get("letra_consecutivo")

        # Si no están disponibles, parsear del consecutivo
        if numero is None:
            parts = cons.split("-")
            if len(parts) >= 3:
                numero_letra = parts[2]

                # Encontrar dónde empieza la letra
                for i, char in enumerate(numero_letra):
                    if char.isalpha():
                        numero = int(numero_letra[:i]) if i > 0 else None
                        letra = numero_letra[i:]
                        break
                else:
                    # No hay letra, es todo el número
                    numero = int(numero_letra) if numero_letra.isdigit() else None

        if numero is not None:
            if letra:
                # Es una planilla fusionada
                if numero not in fusiones_activas:
                    fusiones_activas[numero] = []
                fusiones_activas[numero].append(letra)
            else:
                # Es una planilla individual
                numeros_usados.add(numero)

    # Considerar también los consecutivos EMBEBIDOS en fusiones (datos_originales).
    # Al fusionar p.ej. FUNZA-...-1 y FUNZA-...-2 en FUNZA-...-1A, los originales
    # dejan de ser documentos top-level (quedan dentro de fusion_info.datos_originales)
    # pero sus números SIGUEN ocupados. Sin este bloque, la próxima planilla individual
    # recibiría FUNZA-...-2 y colisionaría con el original embebido (bug de duplicado).
    # Hay índice idx_datos_originales_consecutivo que sostiene esta consulta.
    for _col in (coleccion_pedidos_medical, coleccion_historico):
        for _doc in _col.find(
            {"fusion_info.datos_originales.consecutivo": {"$regex": regex_pattern}},
            {"fusion_info.datos_originales.consecutivo": 1},
        ):
            for _original in (_doc.get("fusion_info") or {}).get("datos_originales", []) or []:
                _n = _numero_de_consecutivo(_original.get("consecutivo", ""))
                if _n is not None:
                    numeros_usados.add(_n)

    logger.info(f"[CONSECUTIVO] Regional: {regional}, Fecha: {fecha_str}")
    logger.info(f"[CONSECUTIVO] Números usados (individuales): {sorted(numeros_usados)}")
    logger.info(f"[CONSECUTIVO] Fusiones activas: {fusiones_activas}")

    if es_fusion:
        # Lógica para fusiones: usar el mismo número base con letras
        if fusion_id:
            # Reutilizar un número base de fusión existente
            # Buscar el fusion_id en documentos existentes
            fusion_existente = coleccion_pedidos_medical.find_one({
                "fusion_info.fusion_id": fusion_id
            })
            if fusion_existente:
                cons_base = fusion_existente.get("consecutivo_base", "")
                if cons_base:
                    parts = cons_base.split("-")
                    if len(parts) >= 3:
                        numero_base = int(''.join([c for c in parts[2] if c.isdigit()]))
                        # Obtener letras ya usadas en esta fusión
                        letras_usadas = fusiones_activas.get(numero_base, [])
                        # Generar letras para las planillas
                        letras = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
                        consecutivos = []
                        letra_idx = 0

                        for i in range(num_fusion):
                            # Encontrar la siguiente letra disponible
                            while letra_idx < len(letras) and letras[letra_idx] in letras_usadas:
                                letra_idx += 1

                            if letra_idx >= len(letras):
                                raise HTTPException(
                                    status_code=500,
                                    detail=f"No hay más letras disponibles para el consecutivo base {prefijo}-{numero_base}"
                                )

                            letra = letras[letra_idx]
                            cons_completo = f"{prefijo}-{numero_base}{letra}"

                            consecutivos.append({
                                "consecutivo": cons_completo,
                                "consecutivo_base": f"{prefijo}-{numero_base}",
                                "numero": numero_base,
                                "letra": letra
                            })

                            letras_usadas.append(letra)
                            letra_idx += 1

                        return {"consecutivos": consecutivos, "numero_base": numero_base}

        # Nueva fusión: usar el número más pequeño de las planillas que se van a fusionar
        # Esto permite recuperar los números originales al dividir
        if numeros_planillas_a_fusionar and len(numeros_planillas_a_fusionar) > 0:
            # Usar el número más pequeño de las planillas que se van a fusionar
            numero_disponible = min(numeros_planillas_a_fusionar)
            logger.info(f"[CONSECUTIVO] Fusión usando número base {numero_disponible} de las planillas originales {numeros_planillas_a_fusionar}")
        else:
            # Si no se proporcionan números, usar el MÁXIMO número existente + 1 (no reutilizar huecos)
            max_numero = 0
            if numeros_usados:
                max_numero = max(numeros_usados)
            if fusiones_activas:
                max_numero = max(max_numero, max(fusiones_activas.keys()))

            numero_disponible = max_numero + 1

        # Generar letras para la fusión
        letras = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
        consecutivos = []

        for i in range(num_fusion):
            if i >= len(letras):
                raise HTTPException(
                    status_code=500,
                    detail=f"No hay suficientes letras para fusionar {num_fusion} planillas"
                )

            letra = letras[i]
            cons_completo = f"{prefijo}-{numero_disponible}{letra}"

            consecutivos.append({
                "consecutivo": cons_completo,
                "consecutivo_base": f"{prefijo}-{numero_disponible}",
                "numero": numero_disponible,
                "letra": letra
            })

        fusiones_activas[numero_disponible] = [letras[i] for i in range(num_fusion)]

        return {
            "consecutivos": consecutivos,
            "numero_base": numero_disponible,
            "fusiones_activas": fusiones_activas
        }

    else:
        # Lógica para planillas individuales: usar el MÁXIMO número existente + 1
        # Esto asegura que los consecutivos no se reutilicen
        max_numero = 0
        if numeros_usados:
            max_numero = max(numeros_usados)
        if fusiones_activas:
            max_numero = max(max_numero, max(fusiones_activas.keys()))

        numero_disponible = max_numero + 1
        cons_completo = f"{prefijo}-{numero_disponible}"

        return {
            "consecutivo": cons_completo,
            "consecutivo_base": cons_completo,
            "numero": numero_disponible,
            "letra": None
        }


def _obtener_festivos_colombia(anio: int) -> List[str]:
    """
    Retorna lista de festivos de Colombia para un año dado (formato YYYY-MM-DD).
    Incluye festivos fijos y móviles (basados en Pascua).
    """
    from datetime import date

    festivos = []

    # Festivos fijos
    festivos_fijos = [
        (1, 1),   # 1 de enero
        (1, 6),   # 6 de enero
        (5, 1),   # 1 de mayo
        (7, 20),  # 20 de julio
        (8, 7),   # 7 de agosto
        (12, 8),  # 8 de diciembre
        (12, 25), # 25 de diciembre
    ]

    def _format_fecha(fecha: date) -> str:
        return fecha.strftime('%Y-%m-%d')

    def _mover_al_lunes(fecha: date) -> date:
        dia_sem = fecha.weekday()
        if dia_sem != 0:  # Si no es lunes
            dias_hasta_lunes = (7 - dia_sem) % 7
            if dias_hasta_lunes == 0:
                dias_hasta_lunes = 7
            return fecha + timedelta(days=dias_hasta_lunes)
        return fecha

    for mes, dia in festivos_fijos:
        festivos.append(_format_fecha(date(anio, mes, dia)))

    # Calcular Pascua
    a = anio % 19
    b = anio // 100
    c = anio % 100
    d = b // 4
    e = b % 4
    f = (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i = c // 4
    k = c % 4
    l = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * l) // 451
    mes_pascua = (h + l - 7 * m + 114) // 31
    dia_pascua = ((h + l - 7 * m + 114) % 31) + 1
    pascua = date(anio, mes_pascua, dia_pascua)

    # Festivos móviles
    jueves_santo = pascua - timedelta(days=3)
    viernes_santo = pascua - timedelta(days=2)
    ascension = _mover_al_lunes(pascua + timedelta(days=39))
    corpus_christi = _mover_al_lunes(pascua + timedelta(days=60))
    sagrada_eucaristia = _mover_al_lunes(pascua + timedelta(days=68))

    festivos.extend([
        _format_fecha(jueves_santo),
        _format_fecha(viernes_santo),
        _format_fecha(ascension),
        _format_fecha(corpus_christi),
        _format_fecha(sagrada_eucaristia)
    ])

    return festivos


def _calcular_rango_3_dias_habiles() -> tuple[str, str]:
    """
    Calcula el rango de fechas: 40 días hábiles anteriores hasta hoy.
    No cuenta fines de semana ni festivos de Colombia.

    Returns:
        Tupla (fecha_inicial, fecha_final) en formato YYYY-MM-DD
    """
    hoy = datetime.now()
    festivos = _obtener_festivos_colombia(hoy.year)

    def es_festivo_o_fin_de_semana(fecha: datetime) -> bool:
        """Verifica si una fecha es festivo o fin de semana"""
        if fecha.weekday() >= 5:  # Sábado (5) o Domingo (6)
            return True
        fecha_str = fecha.strftime('%Y-%m-%d')
        return fecha_str in festivos

    # Restar 40 días hábiles
    dias_habiles_restar = 0
    fecha_actual = hoy

    while dias_habiles_restar < 40:
        fecha_actual -= timedelta(days=1)
        if not es_festivo_o_fin_de_semana(fecha_actual):
            dias_habiles_restar += 1

    fecha_final = hoy.strftime('%Y-%m-%d')
    fecha_inicial = fecha_actual.strftime('%Y-%m-%d')

    logger.info(f"Rango de fechas calculado (40 días hábiles): {fecha_inicial} a {fecha_final}")
    return fecha_inicial, fecha_final


def _get_proxy_url() -> Optional[str]:
    """Obtiene la configuración de proxy desde variables de entorno"""
    proxy_url = os.getenv('VULCANO_PROXY_URL')
    if proxy_url:
        logger.info(f"Proxy configurado: {proxy_url.split('@')[-1]}")
    return proxy_url


def _determinar_tipo_vehiculo(peso_real: float) -> str:
    """
    Determina el tipo de vehículo según el peso real.

    Rangos:
    - Hasta 1.000 kg → CARRY
    - 1.001 a 2.300 kg → NHR
    - 2.301 a 4.500 kg → TURBO
    - 4.501 a 6.100 kg → NIES
    - 6.101 a 9.000 kg → SENCILLO
    - 9.001 a 17.000 kg → PATINETA
    - Más de 17.000 kg → TRACTOMULA
    """
    if peso_real <= 1000:
        return "CARRY"
    elif peso_real <= 2300:
        return "NHR"
    elif peso_real <= 4500:
        return "TURBO"
    elif peso_real <= 6100:
        return "NIES"
    elif peso_real <= 9000:
        return "SENCILLO"
    elif peso_real <= 17000:
        return "PATINETA"
    else:
        return "TRACTOMULA"


def _obtener_tarifa_ruta(centro_costo: str, ruta: str, tipo_vehiculo: str) -> Optional[float]:
    try:
        tarifa = coleccion_tarifas.find_one({
            "ruta": ruta.upper()
        })

        if not tarifa:
            logger.warning(f"No se encontró tarifa para ruta={ruta}")
            return None

        # Mapear tipo_vehiculo al campo en BD
        tipo_map = {
            "CARRY": "carry",
            "NHR": "nhr",
            "TURBO": "turbo",
            "NIES": "nies",
            "SENCILLO": "sencillo",
            "PATINETA": "patineta",
            "TRACTOMULA": "tractomula"
        }

        campo = tipo_map.get(tipo_vehiculo.upper())
        if not campo:
            logger.error(f"Tipo de vehículo no válido: {tipo_vehiculo}")
            return None

        valor = tarifa.get(campo, 0)
        logger.info(f"Tarifa encontrada: ruta={ruta}, tipo={tipo_vehiculo}, valor={valor}")
        return float(valor)

    except Exception as e:
        logger.error(f"Error al obtener tarifa: {str(e)}")
        return None


async def _consultar_api_siscore_planillas(
    fecha_inicial: str,
    fecha_final: str,
    centro_distribucion: str = "TODOS"
) -> dict:
    """
    Consulta el API de Siscore V3 con rango de fechas (igual que pedidos_v3).

    Args:
        fecha_inicial: Fecha inicial en formato YYYY-MM-DD
        fecha_final: Fecha final en formato YYYY-MM-DD
        centro_distribucion: Centro de distribución ("TODOS" o específico)

    Returns:
        Diccionario con la respuesta del API
    """
    payload = {
        "token": SISCORE_V3_TOKEN,
        "fecha_inicial": fecha_inicial,
        "fecha_final": fecha_final,
        "centro_distribucion": centro_distribucion if centro_distribucion else "TODOS",
        "incluir_pedidos_manuales": "SI",
        "pedido_especifico": ""  # Vacío para traer todos los pedidos del rango
    }

    timeout = httpx.Timeout(600.0, connect=120.0)  # 10 minutos total, 2 minutos para conectar
    proxy_url = _get_proxy_url()

    logger.info(f"[API Siscore] Consultando rango: {fecha_inicial} a {fecha_final}")
    logger.info(f"[API Siscore] Centro distribución: {centro_distribucion if centro_distribucion else 'TODOS'}")
    logger.info(f"[API Siscore] Proxy: {'HABILITADO' if proxy_url else 'NO CONFIGURADO'}")

    try:
        async with httpx.AsyncClient(
            timeout=timeout,
            proxy=proxy_url,
            trust_env=False,
        ) as client:
            logger.info(f"[API Siscore] Enviando payload a: {SISCORE_V3_ENDPOINT}")
            logger.info(f"[API Siscore] Payload: {payload}")

            response = await client.post(
                SISCORE_V3_ENDPOINT,
                json=payload,
                headers={"Content-Type": "application/json"}
            )

            logger.info(f"[API Siscore] Status code: {response.status_code}")
            logger.info(f"[API Siscore] Headers: {dict(response.headers)}")

            response.raise_for_status()

            result = response.json()
            logger.info(f"[API Siscore] Respuesta recibida, tipo: {type(result)}")

            # Log específico para ver la estructura de la respuesta
            if isinstance(result, dict):
                logger.info(f"[API Siscore] Claves en respuesta: {list(result.keys())}")
                if 'registros' in result:
                    logger.info(f"[API Siscore] Cantidad de registros: {len(result.get('registros', []))}")
                else:
                    logger.warning(f"[API Siscore] No hay clave 'registros' en la respuesta")
            elif isinstance(result, list):
                logger.info(f"[API Siscore] La respuesta es una lista con {len(result)} elementos")

            return result

    except httpx.HTTPStatusError as e:
        error_msg = f"Error HTTP Siscore: {e.response.status_code}"
        try:
            error_detail = e.response.text[:500]
            error_msg += f" - {error_detail}"
        except:
            pass
        raise RuntimeError(error_msg)
    except httpx.ConnectTimeout:
        raise RuntimeError("Timeout conectando a Siscore. El servidor no respondió.")
    except httpx.ReadTimeout:
        raise RuntimeError("Timeout leyendo respuesta de Siscore. El endpoint tardó demasiado.")
    except Exception as e:
        raise RuntimeError(f"Error consultando Siscore: {type(e).__name__}: {str(e)}")


@router.post("/verificar-planillas-fusionadas")
async def verificar_planillas_fusionadas(request: VerificarFusionadasRequest):
    """
    Verifica si alguna de las planillas está fusionada ANTES de consultar Siscore.
    Evita perder tiempo consultando la API si las planillas ya están fusionadas.
    """
    try:
        logger.info(f"=== VERIFICANDO PLANILLAS FUSIONADAS ===")
        logger.info(f"Planillas a verificar: {request.planillas}")

        planillas_fusionadas = []
        for planilla_num in request.planillas:
            # Al fusionar, los originales se ELIMINAN como docs propios y se embeben en
            # fusion_info (planillas_originales / datos_originales) del documento fusionado.
            # Por eso se detecta buscando si esta planilla es ORIGINAL de alguna fusión,
            # en activos o en el histórico (por si la fusión ya fue despachada a Vulcano).
            query_fusion = {
                "fusion_info.es_fusionada": True,
                "$or": [
                    {"fusion_info.planillas_originales": planilla_num},
                    {"fusion_info.datos_originales.planilla": planilla_num},
                ],
            }
            doc_fusion = coleccion_pedidos_medical.find_one(query_fusion) \
                or coleccion_historico.find_one(query_fusion)
            if doc_fusion:
                planilla_fusionada = doc_fusion.get("planilla") or ""
                consecutivo_fusionada = doc_fusion.get("consecutivo") or ""
                planillas_fusionadas.append({
                    "planilla": planilla_num,
                    "fusionada_en": planilla_fusionada,
                    "consecutivo_fusionada": consecutivo_fusionada
                })
                logger.warning(f"⚠️ Planilla {planilla_num} está fusionada en {planilla_fusionada} (consecutivo: {consecutivo_fusionada})")

        return {
            "planillas_fusionadas": planillas_fusionadas,
            "total_fusionadas": len(planillas_fusionadas)
        }

    except Exception as e:
        logger.error(f"Error al verificar planillas fusionadas: {str(e)}")
        raise HTTPException(
            status_code=500,
            detail=f"Error al verificar planillas fusionadas: {str(e)}"
        )


@router.post("/consultar-planillas")
async def consultar_planillas(request: ConsultaPlanillasRequest):
    """
    Consulta planillas en la API de Siscore V3 filtrando por rango de fechas.
    Calcula automáticamente 3 días hábiles hacia atrás.
    Devuelve todos los registros del rango.

    Args:
        request: Objeto con planillas, fecha_inicio y fecha_fin (puede estar vacío)

    Returns:
        Diccionario con todos los registros del rango de fechas
    """
    try:
        logger.info(f"=== INICIO CONSULTA DE PLANILLAS ===")
        logger.info(f"Planillas solicitadas: {request.planillas}")
        logger.info(f"Perfil: {request.perfil}")
        logger.info(f"Centro distribución solicitado: {request.centro_distribucion}")
        logger.info(f"Rango recibido: {request.fecha_inicio} a {request.fecha_fin}")

        # Calcular rango de 30 días hábiles si no se proporciona
        if not request.fecha_inicio or not request.fecha_fin:
            fecha_inicio, fecha_fin = _calcular_rango_3_dias_habiles()
            logger.info(f"Rango calculado automáticamente: {fecha_inicio} a {fecha_fin}")
        else:
            fecha_inicio = request.fecha_inicio
            fecha_fin = request.fecha_fin

        # Determinar centro de distribución según perfil
        # Si es operativo y tiene centro_distribucion, usarlo
        # Si es perfil global o no tiene centro_distribucion, usar TODOS
        if request.centro_distribucion and request.perfil not in ['ADMIN', 'COORDINADOR', 'CONTROL', 'ANALISTA']:
            # Convertir CO07 o FUNZA al formato especial para Siscore
            if request.centro_distribucion in ['CO07', 'FUNZA']:
                centro_dist = "FUNZA - SAN DIEGO 7G"
            else:
                centro_dist = request.centro_distribucion
            logger.info(f"Filtro aplicado: Operativo con centro_distribucion={centro_dist}")
        else:
            centro_dist = "TODOS"
            logger.info(f"Filtro aplicado: Perfil global o sin centro_distribucion, usando TODOS")

        # Consultar API de Siscore (con filtro de centro de distribución si aplica)
        respuesta_api = await _consultar_api_siscore_planillas(
            fecha_inicial=fecha_inicio,
            fecha_final=fecha_fin,
            centro_distribucion=centro_dist
        )

        # LOG: Mostrar respuesta completa de Siscore
        logger.info(f"=== RESPUESTA COMPLETA DE SISCORE ===")
        logger.info(f"Tipo: {type(respuesta_api)}")
        logger.info(f"Claves: {respuesta_api.keys() if isinstance(respuesta_api, dict) else 'No es dict'}")

        # La respuesta de Siscore tiene la estructura: {ok, total, filtros, data}
        # Los registros están en 'data'
        todos_registros = respuesta_api.get('data', [])

        logger.info(f"Total registros recibidos de Siscore: {len(todos_registros)}")

        # PRIMERO: Filtrar por las planillas que el usuario solicitó
        planillas_set = set(p.strip() for p in request.planillas)
        logger.info(f"Filtrando por planillas solicitadas: {planillas_set}")

        registros_filtrados = [
            reg for reg in todos_registros
            if (reg.get('Planilla') or '').strip() in planillas_set
        ]

        logger.info(f"Registros después de filtrar por planilla: {len(registros_filtrados)}")

        # SEGUNDO: Enriquecer SOLO los registros filtrados: buscar rutas faltantes por Divipola
        for reg in registros_filtrados:
            ruta_siscore = (reg.get('Ruta') or '').strip()
            divipola = (reg.get('Divipola') or '').strip()

            # Solo buscar si la ruta está vacía
            if not ruta_siscore or ruta_siscore == '' or ruta_siscore == '-':
                if divipola:
                    logger.info(f"Planilla {reg.get('Planilla')}: Ruta vacía, buscando por Divipola '{divipola}'")

                    # Buscar en colección de divipolas
                    divipola_doc = coleccion_divipolas.find_one({"divipola": divipola})

                    if divipola_doc:
                        ruta_encontrada = divipola_doc.get('ruta', '')
                        reg['Ruta'] = ruta_encontrada
                        logger.info(f"  ✅ Ruta encontrada en divipolas: {ruta_encontrada}")
                    else:
                        logger.warning(f"  ❌ No se encontró ruta para Divipola '{divipola}'")
                        reg['Ruta'] = '-'
                else:
                    logger.warning(f"  ⚠️ Ruta vacía pero sin Divipola para buscar")
                    reg['Ruta'] = '-'

        # LOG: Mostrar registros filtrados para depurar
        if registros_filtrados:
            logger.info(f"=== REGISTROS FILTRADOS Y ENRIQUECIDOS ===")
            for i, reg in enumerate(registros_filtrados[:5]):
                logger.info(f"Registro {i}: Planilla={reg.get('Planilla', 'N/A')}, Ruta={reg.get('Ruta', 'N/A')}, Divipola={reg.get('Divipola', 'N/A')}")

        # Devolver solo los registros filtrados y enriquecidos
        return {
            "registros": registros_filtrados,
            "total_registros": len(registros_filtrados),
            "fecha_inicio": fecha_inicio,
            "fecha_fin": fecha_fin,
            "planillas_buscadas": request.planillas
        }

    except Exception as e:
        logger.error(f"Error en consulta de planillas: {str(e)}")
        raise HTTPException(
            status_code=500,
            detail=f"Error al consultar planillas: {str(e)}"
        )


def _planillas_ya_tramitadas(planillas: list) -> set:
    """Devuelve el subconjunto de 'planillas' que ya fueron tramitadas (movidas
    al histórico) HOY o AYER (zona Colombia). Incluye planillas que existen como
    doc top-level o como original embebido en una fusión tramitada.

    Una sola consulta con $in (no N find_one). Se usa para:
      - consultar-planillas-bot: omitirlas ANTES de consultar Siscore.
      - guardar-busqueda: revalidar antes de insertar (red de seguridad).
    """
    planillas = [p for p in (planillas or []) if p]
    if not planillas:
        return set()
    _ahora_col = datetime.now(timezone.utc) - _OFFSET_COLOMBIA
    _hoy_col = _ahora_col.strftime("%Y-%m-%d")
    _ayer_col = (_ahora_col - timedelta(days=1)).strftime("%Y-%m-%d")
    _filtro_fecha = {
        "$gte": datetime.strptime(_ayer_col, "%Y-%m-%d") + _OFFSET_COLOMBIA,               # ayer 00:00 Col
        "$lt":  datetime.strptime(_hoy_col,  "%Y-%m-%d") + timedelta(days=1) + _OFFSET_COLOMBIA,  # mañana 00:00 Col
    }
    docs = coleccion_historico.find(
        {
            "fecha_movimiento_historico": _filtro_fecha,
            "$or": [
                {"planilla": {"$in": planillas}},
                {"fusion_info.es_fusionada": True,
                 "fusion_info.datos_originales.planilla": {"$in": planillas}},
            ],
        },
        {"planilla": 1, "fusion_info.datos_originales.planilla": 1},
    )
    tramitadas = set()
    for d in docs:
        if d.get("planilla") in planillas:
            tramitadas.add(d["planilla"])
        for orig in ((d.get("fusion_info") or {}).get("datos_originales") or []):
            if orig.get("planilla") in planillas:
                tramitadas.add(orig["planilla"])
    return tramitadas


@router.post("/consultar-planillas-bot")
def consultar_planillas_bot(request: ConsultaPlanillasRequest):
    """
    Consulta planillas vía el BOT de scraping del portal Siscore (Playwright).
    Reemplaza la fuente del WS de planillas (que dejó de funcionar para este fin)
    y devuelve la MISMA estructura que /siscore/consultar-planillas, de modo que
    el frontend no cambia su lógica de parseo/agrupación/tarifa/guardado.
    El endpoint viejo (/siscore/consultar-planillas) se conserva intacto.

    Es `def` (NO async) a propósito: FastAPI lo ejecuta en el threadpool y así el
    bot corre en su propio ProactorEventLoop (vía el wrapper síncrono), evitando
    el NotImplementedError de subprocess bajo el loop Selector de uvicorn/Windows.
    """
    try:
        # Import diferido: Playwright solo se carga si se invoca este endpoint,
        # así el servidor arranca aunque la dependencia aún no esté instalada.
        from Funciones import bot_siscore
        from Funciones.siscore_excel_mapper import construir_lookup_divipolas

        logger.info(f"=== CONSULTA PLANILLAS (BOT) ===")
        logger.info(f"Planillas solicitadas: {request.planillas}")

        planillas = [p.strip() for p in request.planillas if p and p.strip()]
        if not planillas:
            raise HTTPException(status_code=400, detail="No se recibieron planillas para consultar")

        # PRE-FILTRO: omitir las planillas ya tramitadas (en histórico de
        # hoy/ayes) ANTES de consultar Siscore, para no hacer trabajar al bot
        # innecesariamente. Se devuelven para que el frontend avise al usuario.
        omitidas_ya_tramitadas = sorted(_planillas_ya_tramitadas(planillas))
        if omitidas_ya_tramitadas:
            _omit_set = set(omitidas_ya_tramitadas)
            logger.info(
                f"[BOT] Pre-filtro: {len(_omit_set)} planilla(s) ya tramitadas, "
                f"se omiten de la consulta a Siscore: {omitidas_ya_tramitadas}"
            )
            planillas = [p for p in planillas if p not in _omit_set]

        if not planillas:
            logger.info("[BOT] Todas las planillas solicitadas ya están tramitadas (hoy/ayes).")
            return {
                "registros": [],
                "total_registros": 0,
                "omitidas_ya_tramitadas": omitidas_ya_tramitadas,
                "mensaje": "Todas las planillas solicitadas ya están tramitadas (hoy/ayes).",
            }

        # Lookup de divipolas para enriquecer Ruta/Departamento desde el Destino
        lookup_divipolas = construir_lookup_divipolas(coleccion_divipolas)

        # Reuso de sesión: mantiene un navegador logueado vivo entre requests
        # (evita bloqueos del TMS por exceso de logins).
        try:
            resultado = bot_siscore.session_manager.consultar(
                planillas,
                lookup_divipolas=lookup_divipolas,
            )
        except bot_siscore.BotOcupadoError as e:
            # (2026-12-02) Cupo del bot lleno: 1 consulta en ejecución + cola
            # corta. Antes los requests se apilaban esperando el lock hasta
            # 300 s cada uno (contribuyó al OOM del 1-dic); ahora se rechazan
            # rápido y con mensaje humano.
            raise HTTPException(status_code=429, detail=str(e))
        resultado["omitidas_ya_tramitadas"] = omitidas_ya_tramitadas

        logger.info(
            f"[BOT] Respuesta: {resultado.get('total_registros', 0)} registros, "
            f"{len(resultado.get('errores', []))} errores, "
            f"{len(omitidas_ya_tramitadas)} omitida(s) por ya tramitada(s)"
        )
        return resultado

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error en consulta de planillas (bot): {str(e)}")
        raise HTTPException(
            status_code=500,
            detail=f"Error al consultar planillas (bot): {str(e)}"
        )


@router.get("/test-connection")
async def test_connection():
    """
    Endpoint para probar la conexión con Siscore
    """
    try:
        fecha_inicial, fecha_final = _calcular_rango_3_dias_habiles()

        respuesta = await _consultar_api_siscore_planillas(
            fecha_inicial=fecha_inicial,
            fecha_final=fecha_final,
            planillas=["TEST"]  # Planilla de prueba
        )

        return {
            "status": "connected",
            "message": "Conexión exitosa con Siscore",
            "timestamp": datetime.now().isoformat()
        }

    except Exception as e:
        return {
            "status": "error",
            "message": f"No se pudo conectar con Siscore: {str(e)}",
            "timestamp": datetime.now().isoformat()
        }


@router.get("/obtener-solicitudes-pendientes")
async def obtener_solicitudes_pendientes(usuario: str, perfil: str = "", centro_distribucion: str = ""):
    """
    Obtiene las solicitudes pendientes del usuario en solicitud_veh_medical.
    Para operativos, filtra por centro_distribucion (regional).
    Para perfiles globales (ADMIN, ANALISTA, COORDINADOR, CONTROL), muestra todas.
    """
    try:
        logger.info(f"Obteniendo solicitudes pendientes: usuario={usuario}, perfil={perfil}, centro_distribucion={centro_distribucion}")

        # Perfiles globales que ven todas las regionales
        perfiles_globales = ['ADMIN', 'ANALISTA', 'COORDINADOR', 'CONTROL']

        # Construir filtro
        filtro = {"estado": "pendiente"}

        # Si es operativo y tiene centro_distribucion, filtrar por su regional
        if perfil and perfil not in perfiles_globales and centro_distribucion:
            # Filtrar por centro_distribucion
            filtro["centro_distribucion"] = centro_distribucion
            logger.info(f"Filtro aplicado: Operativo con centro_distribucion={centro_distribucion}")
        else:
            logger.info(f"Filtro aplicado: Perfil global o sin centro_distribucion, mostrando todas las solicitudes")

        solicitudes = list(coleccion_solicitudes.find(filtro).sort("fecha_creacion", -1))

        # Convertir ObjectId a string
        for sol in solicitudes:
            sol["_id"] = str(sol["_id"])

        logger.info(f"Solicitudes encontradas: {len(solicitudes)}")

        return {
            "solicitudes": solicitudes,
            "total": len(solicitudes)
        }

    except Exception as e:
        logger.error(f"Error al obtener solicitudes pendientes: {str(e)}")
        raise HTTPException(
            status_code=500,
            detail=f"Error al obtener solicitudes: {str(e)}"
        )


@router.post("/guardar-solicitud")
async def guardar_solicitud(request: GuardarSolicitudRequest):
    """
    Guarda una solicitud de vehículo en la colección solicitud_veh_medical.
    """
    try:
        logger.info(f"[GUARDAR SOLICITUD] Planilla: {request.planilla}, Placa: {request.placa}, Aforo: {request.aforo}")

        nueva_solicitud = {
            "usuario": request.usuario,
            "perfil": request.perfil,
            "centro_distribucion": request.centro_distribucion,
            "planilla": request.planilla,
            "piezas": request.piezas,
            "peso_real": request.peso_real,
            "ruta": request.ruta,
            "codigos_pedido": request.codigos_pedido,
            "cantidad_pedidos": request.cantidad_pedidos,
            "cliente_origen": request.cliente_origen,
            "municipio_destino": request.municipio_destino,
            "departamento_destino": request.departamento_destino,
            "regional": request.regional,
            "tarifa_calculada": request.tarifa_calculada,
            "tipo_vehiculo": request.tipo_vehiculo,
            "total_solicitado": request.total_solicitado,
            "diferencia": request.total_solicitado - request.tarifa_calculada,
            # (2026-12-09) Cajas de FMC × tarifa vigente, congelado al guardar.
            "valor_planeado_medical": _calcular_valor_planeado_medical({
                "cliente_origen": request.cliente_origen,
                "piezas": request.piezas,
            }),
            "tarifa_base": request.tarifa_base,
            "requiere_descargue": request.requiere_descargue,
            "punto_adicional": request.punto_adicional,
            "desvio": request.desvio,
            "aforo": request.aforo,
            "placa": request.placa,
            "tipo_veh_sicetac": request.tipo_veh_sicetac,
            "estado": "pendiente",
            "fecha_creacion": datetime.now(),
            "fecha_actualizacion": datetime.now()
        }

        result = coleccion_solicitudes.insert_one(nueva_solicitud)
        nueva_solicitud["_id"] = str(result.inserted_id)

        logger.info(f"Solicitud guardada: {nueva_solicitud['_id']} para usuario {request.usuario}")

        return {
            "mensaje": "Solicitud guardada exitosamente",
            "solicitud": nueva_solicitud
        }

    except Exception as e:
        logger.error(f"Error al guardar solicitud: {str(e)}")
        raise HTTPException(
            status_code=500,
            detail=f"Error al guardar solicitud: {str(e)}"
        )


@router.put("/actualizar-solicitud")
async def actualizar_solicitud(request: ActualizarSolicitudRequest):
    """
    Actualiza una solicitud existente en la colección solicitud_veh_medical.
    """
    try:
        from bson import ObjectId

        logger.info(f"[ACTUALIZAR SOLICITUD] ID: {request.solicitud_id}, Placa: {request.placa}, Aforo: {request.aforo}")

        if not ObjectId.is_valid(request.solicitud_id):
            raise HTTPException(status_code=400, detail="ID de solicitud inválido")

        # Campos a actualizar
        campos_actualizar = {
            "planilla": request.planilla,
            "piezas": request.piezas,
            "peso_real": request.peso_real,
            "ruta": request.ruta,
            "codigos_pedido": request.codigos_pedido,
            "cantidad_pedidos": request.cantidad_pedidos,
            "cliente_origen": request.cliente_origen,
            "municipio_destino": request.municipio_destino,
            "departamento_destino": request.departamento_destino,
            "regional": request.regional,
            "tarifa_calculada": request.tarifa_calculada,
            "tipo_vehiculo": request.tipo_vehiculo,
            "total_solicitado": request.total_solicitado,
            "diferencia": request.total_solicitado - request.tarifa_calculada,
            # (2026-12-09) Cajas de FMC × tarifa vigente, congelado al guardar.
            "valor_planeado_medical": _calcular_valor_planeado_medical({
                "cliente_origen": request.cliente_origen,
                "piezas": request.piezas,
            }),
            "tarifa_base": request.tarifa_base,
            "requiere_descargue": request.requiere_descargue,
            "punto_adicional": request.punto_adicional,
            "desvio": request.desvio,
            "aforo": request.aforo,
            "placa": request.placa,
            "tipo_veh_sicetac": request.tipo_veh_sicetac,
            "fecha_actualizacion": datetime.now()
        }

        # Actualizar el documento
        resultado = coleccion_solicitudes.update_one(
            {"_id": ObjectId(request.solicitud_id)},
            {"$set": campos_actualizar}
        )

        if resultado.matched_count == 0:
            raise HTTPException(status_code=404, detail="Solicitud no encontrada")

        logger.info(f"Solicitud actualizada: {request.solicitud_id} por usuario {request.usuario}")

        # Obtener el documento actualizado para retornarlo
        solicitud_actualizada = coleccion_solicitudes.find_one({"_id": ObjectId(request.solicitud_id)})
        solicitud_actualizada["_id"] = str(solicitud_actualizada["_id"])

        return {
            "mensaje": "Solicitud actualizada exitosamente",
            "solicitud": solicitud_actualizada
        }

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error al actualizar solicitud: {str(e)}")
        raise HTTPException(
            status_code=500,
            detail=f"Error al actualizar solicitud: {str(e)}"
        )


@router.post("/enviar-tramite")
async def enviar_tramite(request: EnviarTramiteRequest):
    """
    Envía una solicitud a trámite en la colección tramite_fmc.
    """
    try:
        from bson import ObjectId

        if not ObjectId.is_valid(request.solicitud_id):
            raise HTTPException(status_code=400, detail="ID de solicitud inválido")

        # Obtener la solicitud original
        solicitud_orig = coleccion_solicitudes.find_one({"_id": ObjectId(request.solicitud_id)})

        if not solicitud_orig:
            raise HTTPException(status_code=404, detail="Solicitud no encontrada")

        # Crear el trámite
        tramite = {
            **solicitud_orig,
            "_id_orig": solicitud_orig["_id"],
            "estado": "en_revision",
            "usuario_envio": request.usuario,
            "fecha_envio": datetime.now(),
            "fecha_creacion": datetime.now()
        }

        # Eliminar el _id original para que MongoDB genere uno nuevo
        del tramite["_id"]

        result = coleccion_tramites.insert_one(tramite)
        tramite["_id"] = str(result.inserted_id)

        # Actualizar estado de la solicitud original
        coleccion_solicitudes.update_one(
            {"_id": ObjectId(request.solicitud_id)},
            {"$set": {"estado": "en_tramite", "fecha_actualizacion": datetime.now()}}
        )

        logger.info(f"Trámite enviado: {tramite['_id']} desde solicitud {request.solicitud_id}")

        return {
            "mensaje": "Solicitud enviada a trámite exitosamente",
            "tramite": tramite
        }

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error al enviar trámite: {str(e)}")
        raise HTTPException(
            status_code=500,
            detail=f"Error al enviar trámite: {str(e)}"
        )


@router.get("/rutas")
async def listar_rutas():
    """Lista las rutas que tienen tarifa (para el autocompletar al asignar ruta a una planilla)."""
    try:
        rutas = sorted(set(r for r in coleccion_tarifas.distinct("ruta") if r))
        return {"rutas": rutas}
    except Exception as e:
        logger.error(f"Error al listar rutas: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Error al listar rutas: {str(e)}")


@router.get("/departamento-por-municipio")
async def departamento_por_municipio(municipio: str):
    """
    Devuelve el departamento de una población según la colección `divipolas`
    (la misma fuente que enriquece Ruta/Departamento al consultar planillas).
    La búsqueda normaliza como el mapper: mayúsculas, sin tildes y sin espacios
    laterales. 200 siempre; `encontrado=False` cuando la población no está en
    divipolas (el frontend entonces conserva el departamento actual).
    """
    try:
        from Funciones.siscore_excel_mapper import construir_lookup_divipolas, normalizar_texto
        lookup = construir_lookup_divipolas(coleccion_divipolas)
        div = lookup.get(normalizar_texto(municipio)) or {}
        departamento = (div.get("departamento") or "").strip()
        if departamento:
            return {"encontrado": True, "departamento": departamento}
        return {"encontrado": False, "departamento": None}
    except Exception as e:
        logger.error(f"Error al consultar departamento por municipio: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Error al consultar departamento: {str(e)}")


@router.post("/consultar-tarifa")
async def consultar_tarifa(request: ConsultarTarifaRequest):

    try:
        # Tipo de vehículo: si viene explícito (tipo_veh_sicetac elegido por el usuario),
        # se usa ESE para tarifar; si no, se deriva del peso (comportamiento histórico).
        tipo_vehiculo = (request.tipo_vehiculo or "").strip().upper() or _determinar_tipo_vehiculo(request.peso_real)

        # Obtener tarifa de fletes_rutas_fmc
        tarifa_calculada = _obtener_tarifa_ruta(request.centro_costo, request.ruta, tipo_vehiculo)

        logger.info(f"Tarifa consultada: ruta={request.ruta}, peso={request.peso_real}kg, tipo={tipo_vehiculo} (override={bool(request.tipo_vehiculo)}), tarifa={tarifa_calculada}")

        return {
            "tipo_vehiculo": tipo_vehiculo,
            "tarifa_calculada": tarifa_calculada if tarifa_calculada else 0
        }

    except Exception as e:
        logger.error(f"Error al consultar tarifa: {str(e)}")
        raise HTTPException(
            status_code=500,
            detail=f"Error al consultar tarifa: {str(e)}"
        )


@router.post("/guardar-busqueda")
async def guardar_busqueda(request: GuardarBusquedaRequest):
    """
    Guarda cada planilla como un documento independiente en pedidos_medical (como libros).
    """
    try:
        logger.info(f"=== GUARDAR BÚSQUEDA ===")
        logger.info(f"Usuario: {request.usuario}")
        logger.info(f"Perfil: {request.perfil}")
        logger.info(f"Planillas buscadas: {request.planillas_buscadas}")
        logger.info(f"Cantidad de resultados: {len(request.resultados_consolidados)}")

        # Filtrar planillas NO encontradas: no se guardan en base porque son registros
        # vacíos (piezas=0, peso=0, ruta="-", etc.). Así tampoco se desperdician
        # números de consecutivo para planillas sin información real.
        resultados_a_guardar = [r for r in request.resultados_consolidados if r.get("encontrada")]
        omitidas = len(request.resultados_consolidados) - len(resultados_a_guardar)
        if omitidas:
            planillas_omitidas = [r.get("planilla") for r in request.resultados_consolidados if not r.get("encontrada")]
            logger.info(f"Omitiendo {omitidas} planilla(s) no encontrada(s) — no se guardan en base: {planillas_omitidas}")

        # VERIFICAR si alguna de las planillas buscadas está fusionada.
        # Los originales fusionados se eliminan y se embeben en fusion_info del doc fusionado,
        # así que se detecta buscando si la planilla es original de una fusión (activos o histórico).
        planillas_fusionadas_detectadas = []
        for planilla_num in request.planillas_buscadas:
            query_fusion = {
                "fusion_info.es_fusionada": True,
                "$or": [
                    {"fusion_info.planillas_originales": planilla_num},
                    {"fusion_info.datos_originales.planilla": planilla_num},
                ],
            }
            doc_fusion = coleccion_pedidos_medical.find_one(query_fusion) \
                or coleccion_historico.find_one(query_fusion)
            if doc_fusion:
                planilla_fusionada = doc_fusion.get("planilla") or ""
                consecutivo_fusionada = doc_fusion.get("consecutivo") or ""
                planillas_fusionadas_detectadas.append({
                    "planilla": planilla_num,
                    "fusionada_en": planilla_fusionada,
                    "consecutivo_fusionada": consecutivo_fusionada
                })
                logger.warning(f"⚠️ Planilla {planilla_num} está fusionada en {planilla_fusionada} (consecutivo: {consecutivo_fusionada})")

        fecha_creacion = datetime.now()

        # Agrupar resultados por regional y identificar fusiones
        resultados_por_regional = {}
        fusiones_por_regional = {}  # {regional: [resultados_fusionados]}

        for resultado in resultados_a_guardar:
            # Obtener regional prioritizando:
            # 1. Regional del resultado (que no sea '-' ni 'TODOS' ni vacía)
            # 2. Centro de distribución del resultado (que no sea '-' ni 'TODOS' ni vacío)
            # 3. Centro de costo del resultado
            # 4. Centro de distribución del USUARIO (fallback)
            regional_resultado = resultado.get("regional") or resultado.get("centro_distribucion") or resultado.get("centro_costo")

            # Si la regional del resultado es inválida ('-', 'TODOS', vacía), usar la del usuario
            if not regional_resultado or regional_resultado in ['-', 'TODOS', '']:
                regional_calculada = request.centro_distribucion or "TODOS"
            else:
                regional_calculada = regional_resultado

            # Limpiar y normalizar el nombre de la regional
            regional_calculada = regional_calculada.upper().strip()

            # Si aún queda en inválida, usar TODOS
            if regional_calculada in ['-', 'TODOS', '']:
                regional_calculada = "TODOS"

            # Guardar la regional calculada en el resultado para usarla después
            resultado["regional_calculada"] = regional_calculada

            fusion_info = resultado.get("fusion_info")

            if fusion_info and fusion_info.get("es_fusionada"):
                # Es una planilla fusionada
                if regional_calculada not in fusiones_por_regional:
                    fusiones_por_regional[regional_calculada] = []
                fusiones_por_regional[regional_calculada].append(resultado)
            else:
                # Es una planilla individual
                if regional_calculada not in resultados_por_regional:
                    resultados_por_regional[regional_calculada] = []
                resultados_por_regional[regional_calculada].append(resultado)

        # Procesar fusiones primero (para asignar un solo número base con letras)
        fusiones_procesadas = []  # [(resultado, consecutivo_info), ...]

        for regional, fusionados in fusiones_por_regional.items():
            # Obtener el fusion_id si existe (para reutilizar huecos)
            fusion_id = fusionados[0].get("fusion_info", {}).get("fusion_id") if fusionados else None

            # Extraer los números de las planillas que se van a fusionar
            # Buscar los consecutivos de las planillas originales en MongoDB
            numeros_planillas_a_fusionar = []
            for resultado in fusionados:
                fusion_info = resultado.get("fusion_info", {})
                planillas_originales = fusion_info.get("planillas_originales", [])
                datos_originales = fusion_info.get("datos_originales", []) or []
                datos_por_planilla = {
                    str(original.get("planilla")): original
                    for original in datos_originales
                    if original.get("planilla") is not None
                }

                # Buscar cada planilla original en MongoDB para obtener su consecutivo
                for planilla_num in planillas_originales:
                    doc_original = coleccion_pedidos_medical.find_one({"planilla": planilla_num})
                    if doc_original and doc_original.get("consecutivo"):
                        cons = doc_original.get("consecutivo")
                        # Completar el snapshot embebido con el consecutivo definitivo
                        # antes de eliminar los documentos originales por la fusion.
                        original_embebido = datos_por_planilla.get(str(planilla_num))
                        if original_embebido is not None:
                            original_embebido["consecutivo"] = cons
                            original_embebido["consecutivo_base"] = (
                                doc_original.get("consecutivo_base") or cons
                            )
                            original_embebido["numero_consecutivo"] = doc_original.get("numero_consecutivo")
                            original_embebido["letra_consecutivo"] = doc_original.get("letra_consecutivo")
                        parts = cons.split("-")
                        if len(parts) >= 3:
                            numero_letra = parts[2]
                            # Extraer número (sin letra)
                            numero = None
                            for i, char in enumerate(numero_letra):
                                if char.isalpha():
                                    numero = int(numero_letra[:i]) if i > 0 else None
                                    break
                            else:
                                # No hay letra, es todo el número
                                numero = int(numero_letra) if numero_letra.isdigit() else None

                            if numero is not None:
                                numeros_planillas_a_fusionar.append(numero)
                                logger.info(f"[CONSECUTIVO] Planilla original {planilla_num} tiene número {numero}")

            logger.info(f"[CONSECUTIVO] Números de planillas a fusionar: {numeros_planillas_a_fusionar}")

            # Generar consecutivos para la fusión
            # No permitir que se cree otra fusion inconsistente: todos los
            # originales deben conservar el consecutivo que usa Vulcano.
            originales_sin_consecutivo = [
                str(original.get("planilla") or "-")
                for resultado in fusionados
                for original in (resultado.get("fusion_info", {}).get("datos_originales", []) or [])
                if not original.get("consecutivo")
            ]
            if originales_sin_consecutivo:
                raise HTTPException(
                    status_code=409,
                    detail=(
                        "No se puede guardar la fusion porque faltan los consecutivos "
                        "de las planillas originales: "
                        + ", ".join(originales_sin_consecutivo)
                        + ". Recargue las planillas e intente fusionarlas nuevamente."
                    ),
                )

            try:
                consecutivo_info = _generar_consecutivo(
                    regional=regional,
                    fecha=fecha_creacion,
                    es_fusion=True,
                    num_fusion=len(fusionados),
                    fusion_id=fusion_id,
                    numeros_planillas_a_fusionar=numeros_planillas_a_fusionar if numeros_planillas_a_fusionar else None
                )

                logger.info(f"[CONSECUTIVO] Fusión {regional}: {len(fusionados)} planillas → número base {consecutivo_info.get('numero_base')}")

                # Asignar consecutivos a cada planilla fusionada
                letras = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
                for i, resultado in enumerate(fusionados):
                    cons_info = {
                        "consecutivo": f"{regional}-{fecha_creacion.strftime('%Y%m%d')}-{consecutivo_info.get('numero_base')}{letras[i]}",
                        "consecutivo_base": f"{regional}-{fecha_creacion.strftime('%Y%m%d')}-{consecutivo_info.get('numero_base')}",
                        "numero": consecutivo_info.get('numero_base'),
                        "letra": letras[i],
                        "es_fusionada": True
                    }
                    fusiones_procesadas.append((resultado, cons_info))

            except HTTPException:
                raise
            except Exception as e:
                logger.error(f"Error generando consecutivo para fusión: {str(e)}")
                raise HTTPException(status_code=500, detail=f"Error generando consecutivo: {str(e)}")

        # Procesar planillas individuales por lotes (por regional)
        individuales_procesadas = []  # [(resultado, consecutivo_info), ...]

        for regional, resultados in resultados_por_regional.items():
            # Generar consecutivos para todas las planillas individuales de esta regional de una vez
            try:
                # Obtener el próximo número base disponible
                consecutivo_base = _generar_consecutivo(
                    regional=regional,
                    fecha=fecha_creacion,
                    es_fusion=False
                )
                numero_inicial = consecutivo_base["numero"]

                logger.info(f"[CONSECUTIVO] Individual {regional}: {len(resultados)} planillas comenzando desde {numero_inicial}")

                # Asignar consecutivos secuenciales
                for i, resultado in enumerate(resultados):
                    # Verificar si el resultado ya tiene un consecutivo (por ejemplo, al dividir una fusión)
                    if resultado.get("consecutivo"):
                        # Usar el consecutivo existente
                        cons_completo = resultado.get("consecutivo")
                        cons_base = resultado.get("consecutivo_base", cons_completo)

                        # Extraer número del consecutivo existente
                        numero = None
                        parts = cons_completo.split("-")
                        if len(parts) >= 3:
                            numero_letra = parts[2]
                            for j, char in enumerate(numero_letra):
                                if char.isalpha():
                                    numero = int(numero_letra[:j]) if j > 0 else None
                                    break
                            else:
                                numero = int(numero_letra) if numero_letra.isdigit() else None

                        cons_info_completo = {
                            "consecutivo": cons_completo,
                            "consecutivo_base": cons_base,
                            "numero": numero,
                            "letra": None,
                            "es_fusionada": False
                        }
                        individuales_procesadas.append((resultado, cons_info_completo))
                        logger.info(f"[CONSECUTIVO] Planilla {resultado.get('planilla')}: usando consecutivo existente {cons_completo}")
                    else:
                        # Generar nuevo consecutivo
                        numero = numero_inicial + i
                        cons_completo = f"{regional}-{fecha_creacion.strftime('%Y%m%d')}-{numero}"

                        cons_info_completo = {
                            "consecutivo": cons_completo,
                            "consecutivo_base": cons_completo,
                            "numero": numero,
                            "letra": None,
                            "es_fusionada": False
                        }
                        individuales_procesadas.append((resultado, cons_info_completo))
                        logger.info(f"[CONSECUTIVO] Planilla {resultado.get('planilla')}: {cons_completo}")

            except HTTPException:
                raise
            except Exception as e:
                logger.error(f"Error generando consecutivos para planillas individuales: {str(e)}")
                raise HTTPException(status_code=500, detail=f"Error generando consecutivos: {str(e)}")

        # Combinar todos los resultados procesados
        todos_procesados = fusiones_procesadas + individuales_procesadas

        # OPERATIVO: el campo `regional` se guarda como la bodega de origen
        # (CALI->YUMBO, BARRANQUILLA->JUAN MINA, MEDELLIN->GIRARDOTA). El consecutivo
        # NO se transforma (sigue con el nombre de la regional, ej. CALI-...).
        es_operativo = str(request.perfil or "").upper() == "OPERATIVO"

        # Estado inicial: las planillas creadas por OPERATIVO nacen en CREADO (borrador
        # visible solo para el creador y ADMIN hasta pasarlas a PREAPROBADO). Los demás
        # perfiles siguen naciendo en PREAPROBADO.
        estado_inicial = "CREADO" if es_operativo else "PREAPROBADO"

        # Planillas ya tramitadas (en histórico de hoy/ayes): se omiten al guardar.
        # Red de seguridad: normalmente ya se filtraron al consultar Siscore, pero
        # se revalida aquí por si el estado cambió entre la consulta y el guardado.
        _tramitadas_set = _planillas_ya_tramitadas(
            [resultado.get("planilla") for resultado, _ in todos_procesados]
        )
        omitidas_ya_tramitadas = []

        # Guardar cada resultado como un documento independiente
        for resultado, cons_info in todos_procesados:
            logger.info(f"Procesando planilla: {resultado.get('planilla')} con consecutivo: {cons_info['consecutivo']}")

            planilla_doc = {
                "usuario_registro": request.usuario,  # Quien guardó (auditoría)
                "perfil": request.perfil,
                "centro_distribucion": request.centro_distribucion,
                "planilla": resultado.get("planilla"),
                "encontrada": resultado.get("encontrada", False),
                "piezas": resultado.get("piezas", 0),
                "peso_real": resultado.get("peso_real", 0),
                "peso_sicetac": resultado.get("peso_sicetac", resultado.get("peso_real", 0)),
                "ruta": resultado.get("ruta", "-"),
                "codigo_pedido": resultado.get("codigo_pedido", "-"),
                "cantidad_pedidos": resultado.get("cantidad_pedidos", 0),
                "cliente_origen": resultado.get("cliente_origen", "-"),
                "municipio_destino": resultado.get("municipio_destino", "-"),
                "departamento_destino": resultado.get("departamento_destino", "-"),
                "regional": (regional_a_origen_bodega(resultado.get("regional_calculada"))
                             if es_operativo else resultado.get("regional_calculada")),  # Usar la regional calculada con fallback
                "centro_costo": resultado.get("centro_costo"),
                "tarifa_calculada": resultado.get("tarifa_calculada", 0),
                "tipo_vehiculo": resultado.get("tipo_vehiculo"),
                "total_solicitado": resultado.get("total_solicitado", 0),
                "diferencia": resultado.get("total_solicitado", 0) - resultado.get("tarifa_calculada", 0),
                "flete_cobrado_fmc": resultado.get("flete_cobrado_fmc", 0),
                # (2026-12-09) Cajas de FMC × tarifa vigente, congelado al guardar.
                "valor_planeado_medical": _calcular_valor_planeado_medical(resultado),
                "cantidad_destinos": resultado.get("cantidad_destinos", 0),
                "municipios_destino_lista": resultado.get("municipios_destino_lista", "-"),
                "municipios_con_pedidos": resultado.get("municipios_con_pedidos", {}),
                "fusion_info": resultado.get("fusion_info"),  # Historial de fusión
                "tarifa_base": resultado.get("tarifa_base"),
                "requiere_descargue": resultado.get("requiere_descargue", "NO"),
                "punto_adicional": resultado.get("punto_adicional", False),
                "desvio": resultado.get("desvio", False),
                "aforo": resultado.get("aforo"),
                "placa": resultado.get("placa"),
                "tipo_veh_sicetac": resultado.get("tipo_veh_sicetac"),
                "fecha_creacion": fecha_creacion,
                "fecha_preaprobado": fecha_creacion if estado_inicial == "PREAPROBADO" else None,  # Visible para todos desde la creación (no operativo)
                "estado": resultado.get("estado", estado_inicial),  # CREADO (operativo) / PREAPROBADO (otros); puede ser REQUIERE_APROBACION_* o APROBADO
                "aprobado_por": resultado.get("aprobado_por"),
                "fecha_aprobacion": resultado.get("fecha_aprobacion"),
                # Campos de consecutivo
                "consecutivo": cons_info["consecutivo"],
                "consecutivo_base": cons_info["consecutivo_base"],
                "numero_consecutivo": cons_info["numero"],
                "letra_consecutivo": cons_info["letra"],
                "es_fusionada_consecutivo": cons_info["es_fusionada"],
                "registros_detalle": resultado.get("registros_detalle", []),
            }

            # Bloqueo por municipio restringido (.env): si nacería PREAPROBADO y aplica
            # la regla (FUNZA/JUAN MINA, varios municipios + BOGOTA/BARRANQUILLA), sube
            # a REQUIERE_APROBACION_COORDINADOR.
            if planilla_doc.get("estado") == "PREAPROBADO" and _requiere_autorizacion_municipio(planilla_doc):
                planilla_doc["estado"] = "REQUIERE_APROBACION_COORDINADOR"
                logger.info(
                    f"[BLOQUEO MUNICIPIO] Planilla {planilla_doc.get('planilla')} ({planilla_doc.get('consecutivo')}): "
                    f"varios municipios incluyendo {PARES_REGIONAL_MUNICIPIO.get(_normalizar_municipio_txt(planilla_doc.get('regional')), 'el restringido')} "
                    f"→ REQUIERE_APROBACION_COORDINADOR"
                )

            # Uso del vehículo < 50%: autorización de CONTROL obligatoria aunque
            # el flete cumpla (gana el estado más restrictivo).
            planilla_doc["estado"] = _aplicar_regla_uso_control(planilla_doc.get("estado"), planilla_doc, "(guardar)")

            # Verificar si ya existe un documento con esta planilla
            existente = coleccion_pedidos_medical.find_one({"planilla": resultado.get("planilla")})

            if existente:
                # Actualizar el existente (conservar el consecutivo si ya tiene uno)
                # Preservar el estado y la fecha de preaprobado: una re-consulta no debe
                # rebajar una planilla que ya pasó a PREAPROBADO/APROBADO ni pisar su
                # fecha de visibilidad.
                planilla_doc["estado"] = existente.get("estado") or estado_inicial
                planilla_doc["fecha_preaprobado"] = existente.get("fecha_preaprobado") or planilla_doc.get("fecha_preaprobado")
                # Re-aplicar el bloqueo por municipio también al re-consultar: si el
                # estado preservado es PREAPROBADO y la regla ahora aplica, subir a COORDINADOR.
                if planilla_doc["estado"] == "PREAPROBADO" and _requiere_autorizacion_municipio(planilla_doc):
                    planilla_doc["estado"] = "REQUIERE_APROBACION_COORDINADOR"
                    logger.info(f"[BLOQUEO MUNICIPIO] Planilla {planilla_doc.get('planilla')} re-consultada → REQUIERE_APROBACION_COORDINADOR")
                # Regla de uso < 50% también al re-consultar: si el estado
                # preservado quedó por debajo de CONTROL y el uso aplica, subir.
                planilla_doc["estado"] = _aplicar_regla_uso_control(planilla_doc["estado"], planilla_doc, "(re-consulta)")
                if existente.get("consecutivo"):
                    # Mantener el consecutivo existente y ACTUALIZAR cons_info para devolver al frontend
                    planilla_doc["consecutivo"] = existente.get("consecutivo")
                    planilla_doc["consecutivo_base"] = existente.get("consecutivo_base")
                    planilla_doc["numero_consecutivo"] = existente.get("numero_consecutivo")
                    planilla_doc["letra_consecutivo"] = existente.get("letra_consecutivo")
                    planilla_doc["es_fusionada_consecutivo"] = existente.get("es_fusionada_consecutivo", False)

                    # Actualizar cons_info con el consecutivo existente para devolver al frontend
                    cons_info["consecutivo"] = planilla_doc["consecutivo"]
                    cons_info["consecutivo_base"] = planilla_doc["consecutivo_base"]
                    cons_info["numero"] = planilla_doc["numero_consecutivo"]

                coleccion_pedidos_medical.update_one(
                    {"_id": existente["_id"]},
                    {"$set": planilla_doc}
                )
                logger.info(f"Planilla {resultado.get('planilla')}: actualizada con consecutivo {planilla_doc['consecutivo']}")
            else:
                # Si ya fue tramitada (en histórico de hoy/ayes), omitirla.
                _planilla = resultado.get("planilla")
                if _planilla in _tramitadas_set:
                    omitidas_ya_tramitadas.append(_planilla)
                    logger.info(f"Planilla {_planilla}: omitida al guardar, ya tramitada (en histórico de hoy/ayes)")
                    continue
                # Insertar nuevo
                coleccion_pedidos_medical.insert_one(planilla_doc)
                logger.info(f"Planilla {_planilla}: guardada con consecutivo {planilla_doc['consecutivo']}")

        logger.info(f"Total guardado: {len(resultados_a_guardar)} planillas en pedidos_medical ({omitidas} omitida(s) por no encontrada(s))")

        # ELIMINAR las planillas originales que fueron fusionadas
        # Los datos originales se preservan en fusion_info de la planilla fusionada
        if request.planillas_a_eliminar and len(request.planillas_a_eliminar) > 0:
            logger.info(f"Planillas a eliminar por fusión: {request.planillas_a_eliminar}")

            # 1. Eliminar de pedidos_medical (si aún están ahí)
            resultado_delete = coleccion_pedidos_medical.delete_many(
                {"planilla": {"$in": request.planillas_a_eliminar}}
            )
            logger.info(f"Eliminadas {resultado_delete.deleted_count} planillas de pedidos_medical por fusión")

            # 2. Eliminar de pedidos_medical_historico (si ya fueron movidas por Vulcano)
            resultado_historico_delete = coleccion_historico.delete_many(
                {"planilla": {"$in": request.planillas_a_eliminar}}
            )
            logger.info(f"Eliminadas {resultado_historico_delete.deleted_count} planillas de historico por fusión")

        # Crear mapeo de planilla → consecutivo para devolver al frontend
        planillas_consecutivos = {}
        for resultado, cons_info in todos_procesados:
            planillas_consecutivos[resultado.get('planilla')] = {
                "consecutivo": cons_info['consecutivo'],
                "consecutivo_base": cons_info['consecutivo_base'],
                "numero": cons_info['numero'],
                "letra": cons_info['letra'],
                "es_fusionada": cons_info['es_fusionada']
            }

        return {
            "mensaje": f"Se guardaron/actualizaron {len(resultados_a_guardar) - len(omitidas_ya_tramitadas)} planillas"
                       + (f" ({len(omitidas_ya_tramitadas)} omitida(s) por ya tramitada(s))" if omitidas_ya_tramitadas else "")
                       + (f" ({omitidas} omitida(s) por no encontrada(s))" if omitidas else ""),
            "total": len(resultados_a_guardar) - len(omitidas_ya_tramitadas),
            "omitidas_no_encontradas": omitidas,
            "omitidas_ya_tramitadas": omitidas_ya_tramitadas,
            "consecutivos": planillas_consecutivos,
            "planillas_fusionadas_detectadas": planillas_fusionadas_detectadas
        }

    except Exception as e:
        logger.error(f"Error al guardar búsqueda: {str(e)}")
        raise HTTPException(
            status_code=500,
            detail=f"Error al guardar búsqueda: {str(e)}"
        )


class DividirFusionRequest(BaseModel):
    planilla_fusionada: str
    usuario: str


@router.post("/dividir-fusion")
async def dividir_fusion(request: DividirFusionRequest):
    """
    Divide una planilla fusionada reconstruyendo las planillas originales
    desde fusion_info.datos_originales.
    """
    try:
        logger.info(f"=== DIVIDIR FUSION ===")
        logger.info(f"Planilla fusionada: {request.planilla_fusionada}")
        logger.info(f"Usuario: {request.usuario}")

        # Buscar la planilla fusionada
        fusionada = coleccion_pedidos_medical.find_one({"planilla": request.planilla_fusionada})
        if not fusionada:
            raise HTTPException(status_code=404, detail="Planilla fusionada no encontrada")

        fusion_info = fusionada.get("fusion_info", {})
        if not fusion_info.get("es_fusionada"):
            raise HTTPException(status_code=400, detail="Esta planilla no es una fusion")

        datos_originales = fusion_info.get("datos_originales", [])
        if not datos_originales:
            raise HTTPException(status_code=400, detail="No hay datos originales para reconstruir")

        logger.info(f"Reconstruyendo {len(datos_originales)} planillas originales desde datos_originales")

        # Reconstruir cada planilla original insertandola en pedidos_medical
        resultados_frontend = []
        planillas_consecutivos = {}

        for datos in datos_originales:
            planilla_num = datos.get("planilla")

            # (2026-12-09) Valor planeado del original: el que traía congelado
            # (guardado al fusionar) y, si no existe (fusiones viejas), se calcula.
            vlm_original = datos.get("valor_planeado_medical")
            if vlm_original is None:
                vlm_original = _calcular_valor_planeado_medical(datos)

            # Crear documento para insertar
            doc_insertar = {
                "planilla": planilla_num,
                "encontrada": datos.get("encontrada", True),
                "piezas": datos.get("piezas", 0),
                "peso_real": datos.get("peso_real", 0),
                "ruta": datos.get("ruta", "-"),
                "codigo_pedido": datos.get("codigo_pedido", "-"),
                "cantidad_pedidos": datos.get("cantidad_pedidos", 0),
                "cliente_origen": datos.get("cliente_origen", "-"),
                "municipio_destino": datos.get("municipio_destino", "-"),
                "departamento_destino": datos.get("departamento_destino", "-"),
                "regional": datos.get("regional"),
                "centro_costo": datos.get("centro_costo"),
                "tarifa_calculada": datos.get("tarifa_calculada", 0),
                "tipo_vehiculo": datos.get("tipo_vehiculo", "-"),
                "total_solicitado": datos.get("total_solicitado", 0),
                "tarifa_base": datos.get("tarifa_base"),
                "requiere_descargue": datos.get("requiere_descargue", 0),
                "punto_adicional": datos.get("punto_adicional", 0),
                "desvio": datos.get("desvio", 0),
                "aforo": datos.get("aforo", 0),
                "placa": datos.get("placa", ""),
                "tipo_veh_sicetac": datos.get("tipo_veh_sicetac"),
                "causal": datos.get("causal", ""),
                "cantidad_destinos": datos.get("cantidad_destinos", 0),
                "municipios_destino_lista": datos.get("municipios_destino_lista", "-"),
                "municipios_con_pedidos": datos.get("municipios_con_pedidos", {}),
                "consecutivo": datos.get("consecutivo"),
                "consecutivo_base": datos.get("consecutivo_base"),
                "flete_cobrado_fmc": datos.get("flete_cobrado_fmc", 0),
                "valor_planeado_medical": vlm_original,
                "estado": datos.get("estado", "PREAPROBADO"),
                "fecha_preaprobado": (datos.get("fecha_preaprobado") or datetime.now())
                    if (datos.get("estado", "PREAPROBADO") == "PREAPROBADO") else datos.get("fecha_preaprobado"),
                "aprobado_por": datos.get("aprobado_por"),
                "fecha_aprobacion": datos.get("fecha_aprobacion"),
                "usuario": request.usuario,
                "perfil": fusionada.get("perfil", ""),
                "centro_distribucion": fusionada.get("centro_distribucion", ""),
                "fecha_creacion": datetime.now(),
                "registros_detalle": datos.get("registros_detalle", []),
            }

            # Insertar en pedidos_medical
            coleccion_pedidos_medical.insert_one(doc_insertar)
            logger.info(f"Reconstruida planilla original: {planilla_num} (consecutivo: {datos.get('consecutivo')})")

            # Formato para el frontend
            resultado = {
                "planilla": planilla_num,
                "encontrada": datos.get("encontrada", True),
                "piezas": datos.get("piezas", 0),
                "peso_real": datos.get("peso_real", 0),
                "ruta": datos.get("ruta", "-"),
                "codigo_pedido": datos.get("codigo_pedido", "-"),
                "cantidad_pedidos": datos.get("cantidad_pedidos", 0),
                "cliente_origen": datos.get("cliente_origen", "-"),
                "municipio_destino": datos.get("municipio_destino", "-"),
                "departamento_destino": datos.get("departamento_destino", "-"),
                "regional": datos.get("regional"),
                "centro_costo": datos.get("centro_costo"),
                "tarifa_calculada": datos.get("tarifa_calculada", 0),
                "tipo_vehiculo": datos.get("tipo_vehiculo", "-"),
                "total_solicitado": datos.get("total_solicitado", 0),
                "tarifa_base": datos.get("tarifa_base"),
                "requiere_descargue": datos.get("requiere_descargue", 0),
                "punto_adicional": datos.get("punto_adicional", 0),
                "desvio": datos.get("desvio", 0),
                "aforo": datos.get("aforo", 0),
                "placa": datos.get("placa", ""),
                "tipo_veh_sicetac": datos.get("tipo_veh_sicetac"),
                "causal": datos.get("causal", ""),
                "cantidad_destinos": datos.get("cantidad_destinos", 0),
                "municipios_destino_lista": datos.get("municipios_destino_lista", "-"),
                "municipios_con_pedidos": datos.get("municipios_con_pedidos", {}),
                "fusion_info": None,
                "estado": datos.get("estado", "PREAPROBADO"),
                "aprobado_por": datos.get("aprobado_por"),
                "fecha_aprobacion": datos.get("fecha_aprobacion"),
                "consecutivo": datos.get("consecutivo"),
                "consecutivo_base": datos.get("consecutivo_base"),
                "valor_planeado_medical": vlm_original,
                "guardado": True
            }
            resultados_frontend.append(resultado)

            # Mapeo de consecutivos
            if datos.get("consecutivo"):
                planillas_consecutivos[planilla_num] = {
                    "consecutivo": datos["consecutivo"],
                    "consecutivo_base": datos["consecutivo_base"],
                    "numero": int(datos["consecutivo"].split("-")[-1]) if datos["consecutivo"] else None,
                    "letra": None,
                    "es_fusionada": False
                }

        # Eliminar la planilla fusionada
        coleccion_pedidos_medical.delete_one({"planilla": request.planilla_fusionada})
        logger.info(f"Eliminada planilla fusionada: {request.planilla_fusionada}")

        logger.info(f"Division completada: {len(resultados_frontend)} planillas reconstruidas")

        return {
            "mensaje": f"Se han restaurado {len(resultados_frontend)} planillas originales",
            "planillas": resultados_frontend,
            "consecutivos": planillas_consecutivos
        }

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error al dividir fusion: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Error al dividir fusion: {str(e)}")


# ============= DIVIDIR CONSECUTIVO (una planilla -> varios carros) =============

def _generar_consecutivo_division(consecutivo_original: str, num_carros: int) -> list:
    """
    Genera los consecutivos con letra para dividir una planilla en varios carros.
    Reutiliza el número base de la original y asigna las primeras letras libres.
    Ej: "BARRANQUILLA-20260619-3", 2 carros ->
        [{"consecutivo": "...-3A", "consecutivo_base": "...-3", "numero": 3, "letra": "A"},
         {"consecutivo": "...-3B", ...}]
    """
    if not consecutivo_original:
        raise HTTPException(status_code=400, detail="La planilla no tiene consecutivo para dividir")

    parts = consecutivo_original.split("-")
    if len(parts) < 3:
        raise HTTPException(status_code=400, detail=f"Consecutivo inválido para dividir: {consecutivo_original}")

    solo_digitos = "".join(ch for ch in parts[-1] if ch.isdigit())
    if not solo_digitos:
        raise HTTPException(status_code=400, detail=f"Consecutivo sin número base: {consecutivo_original}")
    numero_base = int(solo_digitos)
    prefijo = "-".join(parts[:-1])  # ej: "BARRANQUILLA-20260619"

    # Letras ya usadas para este número base (en activos e histórico)
    regex_pattern = f"^{prefijo}-{numero_base}[A-Z]?$"
    _query = {"consecutivo": {"$regex": regex_pattern}}
    _projection = {"letra_consecutivo": 1, "consecutivo": 1}
    existentes = list(coleccion_pedidos_medical.find(_query, _projection)) \
        + list(coleccion_historico.find(_query, _projection))

    letras_usadas = set()
    for doc in existentes:
        letra = doc.get("letra_consecutivo")
        if not letra:
            ult = doc.get("consecutivo", "").split("-")[-1]
            letra = "".join(ch for ch in ult if ch.isalpha())
        if letra:
            letras_usadas.add(str(letra).upper())

    letras = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
    consecutivos = []
    letra_idx = 0
    for _ in range(num_carros):
        while letra_idx < len(letras) and letras[letra_idx] in letras_usadas:
            letra_idx += 1
        if letra_idx >= len(letras):
            raise HTTPException(status_code=500, detail="No hay más letras disponibles para dividir")
        letra = letras[letra_idx]
        consecutivos.append({
            "consecutivo": f"{prefijo}-{numero_base}{letra}",
            "consecutivo_base": f"{prefijo}-{numero_base}",
            "numero": numero_base,
            "letra": letra,
        })
        letras_usadas.add(letra)
        letra_idx += 1
    return consecutivos


class DividirConsecutivoRequest(BaseModel):
    """Divide una planilla en varios carros. El frontend ya calculó tipo_vehiculo y tarifa por carro."""
    planilla: str
    usuario: Optional[str] = None
    carros: List[dict]  # [{peso, tipo_vehiculo, tarifa_calculada, tarifa_base, total_solicitado}, ...]


class UnirCarrosRequest(BaseModel):
    """Revierte una división: elimina los carros y reconstruye la original."""
    planilla: str
    usuario: Optional[str] = None


@router.post("/dividir-consecutivo")
async def dividir_consecutivo(request: DividirConsecutivoRequest):
    """
    Divide una planilla en N 'carros' (mismo consecutivo base con letra A/B/C/D).
    Valida que la suma de pesos == peso total de la original, duplica los datos de la
    original en cada carro (solo cambian peso/tipo/flete) y elimina la original.
    """
    try:
        original = coleccion_pedidos_medical.find_one({"planilla": request.planilla})
        if not original:
            raise HTTPException(status_code=404, detail=f"Planilla {request.planilla} no encontrada")

        carros = request.carros or []
        if len(carros) < 2 or len(carros) > 4:
            raise HTTPException(status_code=400, detail="Debe dividir entre 2 y 4 carros")

        # Validar suma de pesos == peso total (tolerancia ±1 kg)
        try:
            peso_total_original = float(original.get("peso_real", 0) or 0)
        except (TypeError, ValueError):
            peso_total_original = 0
        suma_pesos = 0.0
        for c in carros:
            try:
                suma_pesos += float(c.get("peso", 0) or 0)
            except (TypeError, ValueError):
                raise HTTPException(status_code=400, detail="Los pesos deben ser numéricos")
        if abs(suma_pesos - peso_total_original) > 1:
            raise HTTPException(
                status_code=400,
                detail=f"La suma de pesos ({suma_pesos}) no coincide con el peso total de la planilla ({peso_total_original})"
            )

        # Generar consecutivos con letra (3A, 3B, ...)
        consecutivos = _generar_consecutivo_division(original.get("consecutivo", ""), len(carros))

        # Snapshot de la original para poder revertir (unir)
        snapshot_campos = [
            "planilla", "piezas", "peso_real", "ruta", "codigo_pedido", "cantidad_pedidos",
            "cliente_origen", "municipio_destino", "departamento_destino", "regional",
            "centro_costo", "tarifa_calculada", "tipo_vehiculo", "total_solicitado",
            "tarifa_base", "requiere_descargue", "punto_adicional", "desvio", "aforo",
            "placa", "tipo_veh_sicetac", "cantidad_destinos", "municipios_destino_lista",
            "municipios_con_pedidos", "consecutivo", "consecutivo_base", "numero_consecutivo",
            "flete_cobrado_fmc", "estado", "aprobado_por", "fecha_aprobacion", "registros_detalle",
            "valor_planeado_medical",
        ]
        datos_original = {k: original.get(k) for k in snapshot_campos if k in original}

        fecha_now = datetime.now()
        carros_creados = []   # [{planilla, letra, peso}] para division_info
        docs_a_insertar = []

        # Estado de los carros: si la original era borrador CREADO (operativo trabajando),
        # los carros heredan CREADO para que el operativo pueda seguir editándolos
        # (misma regla que guardar-busqueda y la fusión). En cualquier otro estado,
        # la división invalida lo anterior y los carros vuelven a PREAPROBADO.
        estado_carros = "CREADO" if original.get("estado") == "CREADO" else "PREAPROBADO"

        for i, carro in enumerate(carros):
            cons = consecutivos[i]
            peso_carro = float(carro.get("peso", 0) or 0)
            tarifa = float(carro.get("tarifa_calculada", 0) or 0)
            tarifa_base = carro.get("tarifa_base")
            if tarifa_base is None:
                tarifa_base = tarifa
            tarifa_base = float(tarifa_base or 0)
            total_solicitado = float(carro.get("total_solicitado", 0) or 0)
            tipo_veh = carro.get("tipo_vehiculo") or original.get("tipo_vehiculo", "")

            planilla_carro = f"{request.planilla}-{cons['letra']}"

            doc = {
                "usuario_registro": request.usuario or original.get("usuario_registro"),
                "perfil": original.get("perfil"),
                "centro_distribucion": original.get("centro_distribucion"),
                "planilla": planilla_carro,
                "encontrada": True,
                "piezas": original.get("piezas", 0),
                "peso_real": peso_carro,
                "ruta": original.get("ruta", "-"),
                "codigo_pedido": original.get("codigo_pedido", "-"),
                "cantidad_pedidos": original.get("cantidad_pedidos", 0),
                "cliente_origen": original.get("cliente_origen", "-"),
                "municipio_destino": original.get("municipio_destino", "-"),
                "departamento_destino": original.get("departamento_destino", "-"),
                "regional": original.get("regional"),
                "centro_costo": original.get("centro_costo"),
                "tarifa_calculada": tarifa,
                "tipo_vehiculo": tipo_veh,
                "total_solicitado": total_solicitado,
                "diferencia": total_solicitado - tarifa,
                "flete_cobrado_fmc": original.get("flete_cobrado_fmc", 0),
                # (2026-12-09) Los carros heredan las piezas/registros de la original:
                # mismo valor planeado congelado.
                "valor_planeado_medical": original.get("valor_planeado_medical"),
                "cantidad_destinos": original.get("cantidad_destinos", 0),
                "municipios_destino_lista": original.get("municipios_destino_lista", "-"),
                "municipios_con_pedidos": original.get("municipios_con_pedidos", {}),
                "fusion_info": None,
                "tarifa_base": tarifa_base,
                "requiere_descargue": original.get("requiere_descargue", 0),
                "punto_adicional": original.get("punto_adicional", 0),
                "desvio": original.get("desvio", 0),
                "aforo": original.get("aforo"),
                "placa": original.get("placa"),
                "tipo_veh_sicetac": original.get("tipo_veh_sicetac"),
                "fecha_creacion": fecha_now,
                "estado": estado_carros,
                "aprobado_por": None,
                "fecha_aprobacion": None,
                "consecutivo": cons["consecutivo"],
                "consecutivo_base": cons["consecutivo_base"],
                "numero_consecutivo": cons["numero"],
                "letra_consecutivo": cons["letra"],
                "es_fusionada_consecutivo": True,
                "registros_detalle": original.get("registros_detalle", []),
                "division_info": {
                    "es_dividida": True,
                    "planilla_original": request.planilla,
                    "consecutivo_original": original.get("consecutivo"),
                    "datos_original": datos_original,
                    "carros": [],  # se rellena abajo con todos los carros
                    "fecha_division": fecha_now,
                    "usuario": request.usuario,
                },
            }
            carros_creados.append({"planilla": planilla_carro, "letra": cons["letra"], "peso": peso_carro})
            docs_a_insertar.append(doc)

        # Rellenar la lista de carros en el division_info de cada uno
        for doc in docs_a_insertar:
            doc["division_info"]["carros"] = carros_creados

        # Insertar carros y eliminar la original
        for doc in docs_a_insertar:
            coleccion_pedidos_medical.insert_one(doc)
        coleccion_pedidos_medical.delete_one({"planilla": request.planilla})

        consecutivos_map = {
            d["planilla"]: {"consecutivo": d["consecutivo"], "consecutivo_base": d["consecutivo_base"]}
            for d in docs_a_insertar
        }
        logger.info(
            f"[DIVIDIR CONSECUTIVO] {request.planilla} -> {len(docs_a_insertar)} carros: "
            f"{[c['planilla'] for c in carros_creados]}"
        )

        return {
            "mensaje": f"Planilla dividida en {len(docs_a_insertar)} carros",
            "carros": [dict({k: v for k, v in d.items() if k != "_id"}, guardado=True, encontrada=True) for d in docs_a_insertar],
            "consecutivos": consecutivos_map,
        }

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error al dividir consecutivo: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Error al dividir consecutivo: {str(e)}")


@router.post("/unir-carros")
async def unir_carros(request: UnirCarrosRequest):
    """
    Revierte una división de consecutivo: elimina todos los carros y reconstruye
    la planilla original desde division_info.datos_original.
    """
    try:
        carro = coleccion_pedidos_medical.find_one({"planilla": request.planilla})
        if not carro:
            raise HTTPException(status_code=404, detail=f"Planilla {request.planilla} no encontrada")

        division_info = carro.get("division_info") or {}
        if not division_info.get("es_dividida"):
            raise HTTPException(status_code=400, detail="Esta planilla no es un carro dividido")

        planillas_carros = [c.get("planilla") for c in (division_info.get("carros") or []) if c.get("planilla")]
        if request.planilla not in planillas_carros:
            planillas_carros.append(request.planilla)

        # Eliminar todos los carros (activos e histórico)
        if planillas_carros:
            coleccion_pedidos_medical.delete_many({"planilla": {"$in": planillas_carros}})
            coleccion_historico.delete_many({"planilla": {"$in": planillas_carros}})

        # Reconstruir la original desde el snapshot
        d = division_info.get("datos_original") or {}
        original_restaurada = {
            "usuario_registro": request.usuario or carro.get("usuario_registro"),
            "perfil": carro.get("perfil"),
            "centro_distribucion": carro.get("centro_distribucion"),
            "planilla": division_info.get("planilla_original") or d.get("planilla"),
            "encontrada": True,
            "piezas": d.get("piezas", 0),
            "peso_real": d.get("peso_real", 0),
            "ruta": d.get("ruta", "-"),
            "codigo_pedido": d.get("codigo_pedido", "-"),
            "cantidad_pedidos": d.get("cantidad_pedidos", 0),
            "cliente_origen": d.get("cliente_origen", "-"),
            "municipio_destino": d.get("municipio_destino", "-"),
            "departamento_destino": d.get("departamento_destino", "-"),
            "regional": d.get("regional"),
            "centro_costo": d.get("centro_costo"),
            "tarifa_calculada": d.get("tarifa_calculada", 0),
            "tipo_vehiculo": d.get("tipo_vehiculo", "-"),
            "total_solicitado": d.get("total_solicitado", 0),
            "diferencia": (d.get("total_solicitado", 0) or 0) - (d.get("tarifa_calculada", 0) or 0),
            "flete_cobrado_fmc": d.get("flete_cobrado_fmc", 0),
            # (2026-12-09) Se restaura el valor congelado del snapshot de la división.
            "valor_planeado_medical": d.get("valor_planeado_medical"),
            "cantidad_destinos": d.get("cantidad_destinos", 0),
            "municipios_destino_lista": d.get("municipios_destino_lista", "-"),
            "municipios_con_pedidos": d.get("municipios_con_pedidos", {}),
            "fusion_info": None,
            "tarifa_base": d.get("tarifa_base"),
            "requiere_descargue": d.get("requiere_descargue", 0),
            "punto_adicional": d.get("punto_adicional", 0),
            "desvio": d.get("desvio", 0),
            "aforo": d.get("aforo"),
            "placa": d.get("placa"),
            "tipo_veh_sicetac": d.get("tipo_veh_sicetac"),
            "fecha_creacion": datetime.now(),
            "estado": d.get("estado", "PREAPROBADO"),
            "aprobado_por": d.get("aprobado_por"),
            "fecha_aprobacion": d.get("fecha_aprobacion"),
            "consecutivo": d.get("consecutivo"),
            "consecutivo_base": d.get("consecutivo_base"),
            "numero_consecutivo": d.get("numero_consecutivo"),
            "letra_consecutivo": None,
            "es_fusionada_consecutivo": False,
            "registros_detalle": d.get("registros_detalle", []),
            "division_info": None,
        }
        coleccion_pedidos_medical.insert_one(original_restaurada)
        logger.info(f"[UNIR CARROS] Restaurada original {original_restaurada['planilla']} desde división")

        return {
            "mensaje": f"Carros unidos; restaurada planilla {original_restaurada['planilla']}",
            "planilla": dict({k: v for k, v in original_restaurada.items() if k != "_id"}, guardado=True, encontrada=True),
        }

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error al unir carros: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Error al unir carros: {str(e)}")


@router.put("/actualizar-planilla-pedidos")
async def actualizar_planilla_pedidos(request: ActualizarPlanillaPedidosRequest):
    """
    Actualiza una planilla específica en la colección pedidos_medical.
    Incluye trazabilidad completa de modificaciones.
    """
    try:
        logger.info(f"[ACTUALIZAR PLANILLA PEDIDOS] Planilla: {request.planilla}, Usuario: {request.usuario_modificacion}")

        # Obtener el documento actual antes de actualizar (para trazabilidad)
        doc_actual = coleccion_pedidos_medical.find_one({"planilla": request.planilla})
        if not doc_actual:
            logger.warning(f"[ACTUALIZAR PLANILLA PEDIDOS] No se encontró planilla: {request.planilla}")
            raise HTTPException(status_code=404, detail=f"Planilla {request.planilla} no encontrada en pedidos_medical")

        # Validar ahorro operativo: no puede superar los $5.000.000
        if request.ahorro is not None and request.ahorro > 5000000:
            raise HTTPException(status_code=400, detail="El ahorro no puede ser superior a $5.000.000")

        fecha_actual = datetime.now()

        # Crear registro de historial de cambios
        historial_cambios = doc_actual.get("historial_cambios", [])

        # Detectar qué campos cambiaron y registrar en historial
        campos_modificados = []
        if request.tarifa_base is not None and request.tarifa_base != doc_actual.get("tarifa_base"):
            campos_modificados.append({
                "campo": "tarifa_base",
                "valor_anterior": doc_actual.get("tarifa_base"),
                "valor_nuevo": request.tarifa_base
            })
        if request.tarifa_calculada is not None and request.tarifa_calculada != doc_actual.get("tarifa_calculada"):
            campos_modificados.append({
                "campo": "tarifa_calculada",
                "valor_anterior": doc_actual.get("tarifa_calculada"),
                "valor_nuevo": request.tarifa_calculada
            })
        if request.requiere_descargue != doc_actual.get("requiere_descargue"):
            campos_modificados.append({
                "campo": "requiere_descargue",
                "valor_anterior": doc_actual.get("requiere_descargue"),
                "valor_nuevo": request.requiere_descargue
            })
        if request.punto_adicional != doc_actual.get("punto_adicional"):
            campos_modificados.append({
                "campo": "punto_adicional",
                "valor_anterior": doc_actual.get("punto_adicional"),
                "valor_nuevo": request.punto_adicional
            })
        if request.desvio != doc_actual.get("desvio"):
            campos_modificados.append({
                "campo": "desvio",
                "valor_anterior": doc_actual.get("desvio"),
                "valor_nuevo": request.desvio
            })
        if request.aforo is not None and request.aforo != doc_actual.get("aforo"):
            campos_modificados.append({
                "campo": "aforo",
                "valor_anterior": doc_actual.get("aforo"),
                "valor_nuevo": request.aforo
            })
        if request.placa is not None and request.placa != doc_actual.get("placa"):
            campos_modificados.append({
                "campo": "placa",
                "valor_anterior": doc_actual.get("placa"),
                "valor_nuevo": request.placa
            })
        if request.tipo_veh_sicetac is not None and request.tipo_veh_sicetac != doc_actual.get("tipo_veh_sicetac"):
            campos_modificados.append({
                "campo": "tipo_veh_sicetac",
                "valor_anterior": doc_actual.get("tipo_veh_sicetac"),
                "valor_nuevo": request.tipo_veh_sicetac
            })
        if request.causal != doc_actual.get("causal"):
            campos_modificados.append({
                "campo": "causal",
                "valor_anterior": doc_actual.get("causal"),
                "valor_nuevo": request.causal
            })
        # Observación textual de la causal (texto libre, opcional, máx. 1000 chars)
        obs_causal_nueva = (request.observacion_causal or "")[:1000]
        if obs_causal_nueva != (doc_actual.get("observacion_causal") or ""):
            campos_modificados.append({
                "campo": "observacion_causal",
                "valor_anterior": doc_actual.get("observacion_causal"),
                "valor_nuevo": obs_causal_nueva
            })

        # Registrar cambio de estado
        estado_anterior = doc_actual.get("estado", "PREAPROBADO")
        # Bloqueo por municipio restringido (.env): la edición no puede dejar la planilla
        # en PREAPROBADO si aplica la regla (mismo criterio que el sobrecosto de flete).
        if request.estado == "PREAPROBADO" and _requiere_autorizacion_municipio(doc_actual):
            request.estado = "REQUIERE_APROBACION_COORDINADOR"
            logger.info(f"[BLOQUEO MUNICIPIO] Planilla {request.planilla}: edición → REQUIERE_APROBACION_COORDINADOR (municipio restringido)")
        # Regla de uso < 50%: la edición no puede dejar la planilla por debajo de
        # CONTROL. Se evalúa sobre el doc MEZCLADO con los campos editables que
        # cambian el uso (el tipo SICETAC puede venir en la propia edición).
        doc_editado = dict(doc_actual)
        if request.tipo_veh_sicetac:
            doc_editado["tipo_veh_sicetac"] = request.tipo_veh_sicetac
        request.estado = _aplicar_regla_uso_control(request.estado, doc_editado, "(edición)")
        if request.estado is not None and request.estado != estado_anterior:
            campos_modificados.append({
                "campo": "estado",
                "valor_anterior": estado_anterior,
                "valor_nuevo": request.estado
            })

        # Si hay cambios, agregar al historial
        if campos_modificados:
            nuevo_historial = {
                "fecha": fecha_actual,
                "usuario": request.usuario_modificacion,
                "accion": "edicion",
                "campos_modificados": campos_modificados,
                "causal": request.causal
            }
            historial_cambios.append(nuevo_historial)

        # Calcular diferencia contra la tarifa teórica que queda guardada.
        tarifa_calculada_final = (
            request.tarifa_calculada
            if request.tarifa_calculada is not None
            else (doc_actual.get("tarifa_calculada", 0) or 0)
        )
        diferencia = (request.total_solicitado or 0) - tarifa_calculada_final

        # Campos a actualizar
        campos_actualizar = {
            "tarifa_base": request.tarifa_base,
            "tarifa_calculada": tarifa_calculada_final,
            "requiere_descargue": request.requiere_descargue,
            "punto_adicional": request.punto_adicional,
            "desvio": request.desvio,
            "aforo": request.aforo,
            "placa": request.placa,
            "tipo_veh_sicetac": request.tipo_veh_sicetac,
            "peso_sicetac": request.peso_sicetac,
            "total_solicitado": request.total_solicitado,
            "diferencia": diferencia,
            "causal": request.causal,
            "ahorro": request.ahorro if request.ahorro is not None else 0,
            "observacion": request.observacion or "",
            "observacion_causal": obs_causal_nueva,
            # Trazabilidad de modificación
            "usuario_modificacion": request.usuario_modificacion,
            "fecha_modificacion": fecha_actual,
            "historial_cambios": historial_cambios
        }

        # Si se envía ruta (edición de ruta), actualizarla
        if request.ruta is not None:
            campos_actualizar["ruta"] = request.ruta

        # Si se envía municipio_destino (cambio manual del municipio principal), actualizarlo.
        # Es un cambio puramente de etiqueta: NO afecta tarifa, total, estado ni la lista de municipios.
        if request.municipio_destino is not None:
            campos_actualizar["municipio_destino"] = request.municipio_destino
            if request.municipio_destino != doc_actual.get("municipio_destino"):
                campos_modificados.append({
                    "campo": "municipio_destino",
                    "valor_anterior": doc_actual.get("municipio_destino"),
                    "valor_nuevo": request.municipio_destino
                })

        # Ídem departamento_destino: viaja junto al municipio principal (derivado de divipolas
        # en el frontend). También es un cambio de etiqueta, sin efecto en cálculos.
        if request.departamento_destino is not None:
            campos_actualizar["departamento_destino"] = request.departamento_destino
            if request.departamento_destino != doc_actual.get("departamento_destino"):
                campos_modificados.append({
                    "campo": "departamento_destino",
                    "valor_anterior": doc_actual.get("departamento_destino"),
                    "valor_nuevo": request.departamento_destino
                })

        # Si se envía estado, actualizarlo
        if request.estado is not None:
            campos_actualizar["estado"] = request.estado
            # Registrar la fecha en que dejó de ser CREADO (visible para todos) la primera
            # vez que ocurre; no sobreescribir si ya existía.
            if doc_actual.get("estado") == "CREADO" and request.estado != "CREADO" and not doc_actual.get("fecha_preaprobado"):
                campos_actualizar["fecha_preaprobado"] = fecha_actual
            if request.estado == "REQUIERE_APROBACION" and estado_anterior != "REQUIERE_APROBACION":
                # Si cambia a REQUIERE_APROBACION, registrar quién solicitó autorización
                campos_actualizar["usuario_solicitud_autorizacion"] = request.usuario_modificacion
                campos_actualizar["fecha_solicitud_autorizacion"] = fecha_actual
            if request.estado != "APROBADO":
                # Limpiar campos de aprobación si no está aprobada
                campos_actualizar["aprobado_por"] = None
                campos_actualizar["fecha_aprobacion"] = None
            else:
                campos_actualizar["aprobado_por"] = request.aprobado_por
                campos_actualizar["fecha_aprobacion"] = request.fecha_aprobacion

        # Actualizar el documento
        resultado = coleccion_pedidos_medical.update_one(
            {"planilla": request.planilla},
            {"$set": campos_actualizar}
        )

        if resultado.matched_count == 0:
            logger.warning(f"[ACTUALIZAR PLANILLA PEDIDOS] No se encontró planilla: {request.planilla}")
            raise HTTPException(status_code=404, detail=f"Planilla {request.planilla} no encontrada en pedidos_medical")

        logger.info(f"[ACTUALIZAR PLANILLA PEDIDOS] Planilla {request.planilla} actualizada - Modified: {resultado.modified_count}")
        logger.info(f"[TRAZABILIDAD] Usuario: {request.usuario_modificacion}, Fecha: {fecha_actual}")

        return {
            "mensaje": "Planilla actualizada exitosamente en pedidos_medical",
            "planilla": request.planilla,
            "modified_count": resultado.modified_count,
            "trazabilidad": {
                "usuario_modificacion": request.usuario_modificacion,
                "fecha_modificacion": fecha_actual.isoformat(),
                "estado_anterior": estado_anterior,
                "estado_nuevo": request.estado
            }
        }

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error al actualizar planilla en pedidos_medical: {str(e)}")
        raise HTTPException(
            status_code=500,
            detail=f"Error al actualizar planilla: {str(e)}"
        )


# ── Autorización por perfil REAL en actualizar-estado-planilla ──────────────────
# El backend NO confía en el frontend: resuelve el usuario (aprobado_por) en
# baseusuarios y autoriza cada transición con el perfil real (mismo patrón que
# otros_costos._resolver_usuario).
PERFILES_APROBAR = {"ADMIN", "CONTROL", "COORDINADOR"}
PERFILES_APROBAR_PREAPROBADO = {"ADMIN", "CONTROL", "COORDINADOR", "ANALISTA"}  # PREAPROBADO → APROBADO (2026-09-17: ANALISTA vuelve a aprobar, solo las que NO requieren autorización)
PERFILES_APROBAR_CONTROL = {"ADMIN", "CONTROL"}       # REQUIERE_APROBACION_CONTROL (>7%)
PERFILES_DEVOLVER = {"ADMIN", "CONTROL", "COORDINADOR"}  # CREADO con motivo (rechazo)
PERFILES_REABRIR = {"ADMIN", "ANALISTA"}              # CREADO sin motivo (reapertura)
PERFILES_ENVIAR = {"ADMIN", "OPERATIVO"}              # CREADO → PREAPROBADO / REQUIERE_APROBACION_*


def _resolver_usuario_estado(usuario: str) -> dict:
    """Perfil real del usuario desde baseusuarios. 401 si falta/no existe, 403 si inactivo."""
    if not usuario or not str(usuario).strip():
        raise HTTPException(status_code=401, detail="No autenticado")
    u = str(usuario).strip().upper()
    doc = coleccion_baseusuarios.find_one({"usuario": u})
    if not doc:
        raise HTTPException(status_code=401, detail=f"Usuario '{u}' no válido")
    if not doc.get("activo", True):
        raise HTTPException(status_code=403, detail="Usuario inactivo")
    return {"usuario": doc["usuario"], "perfil": (doc.get("perfil") or "").strip().upper()}


@router.put("/actualizar-estado-planilla")
async def actualizar_estado_planilla(request: ActualizarEstadoPlanillaRequest):
    """
    Actualiza el estado de aprobación de una planilla en pedidos_medical.
    Incluye trazabilidad de aprobación en el historial.
    """
    try:
        logger.info(f"=== ACTUALIZAR ESTADO PLANILLA ===")
        logger.info(f"Planilla: {request.planilla}")
        logger.info(f"Estado: {request.estado}")
        logger.info(f"Aprobado por: {request.aprobado_por}")

        # Obtener el documento actual antes de actualizar (para trazabilidad)
        doc_actual = coleccion_pedidos_medical.find_one({"planilla": request.planilla})
        if not doc_actual:
            logger.warning(f"[ACTUALIZAR ESTADO PLANILLA] No se encontró planilla: {request.planilla}")
            raise HTTPException(status_code=404, detail=f"Planilla {request.planilla} no encontrada en pedidos_medical")

        fecha_actual = _hora_confiable_utc()
        estado_anterior = doc_actual.get("estado", "PREAPROBADO")

        # Obtener historial existente
        historial_cambios = doc_actual.get("historial_cambios", [])

        # Detectar DEVOLUCIÓN a CREADO con motivo (rechazo de coordinador/control/admin
        # para que el operativo corrija). Se distingue de la reapertura genérica (sin motivo).
        motivo = (request.motivo_devolucion or "").strip()
        es_devolucion = request.estado == "CREADO" and bool(motivo)

        # Observación opcional al aprobar (solo se guarda si aprueba). Al volver a
        # aprobar se reemplaza (None limpia la anterior si no se envía de nuevo).
        observacion_aprobacion = (request.observacion_aprobacion or "").strip()
        if len(observacion_aprobacion) > 500:
            raise HTTPException(
                status_code=400,
                detail="La observación de aprobación no puede superar 500 caracteres.",
            )

        # Bloqueo por municipio restringido (.env): al "Enviar" una planilla que aplicaría
        # a PREAPROBADO con varios municipios incluyendo el restringido de su regional,
        # sube a REQUIERE_APROBACION_COORDINADOR. Se muta request.estado ANTES para que
        # el historial y la notificación al coordinador usen el estado final real.
        if request.estado == "PREAPROBADO" and _requiere_autorizacion_municipio(doc_actual):
            request.estado = "REQUIERE_APROBACION_COORDINADOR"
            logger.info(f"[BLOQUEO MUNICIPIO] Planilla {request.planilla}: Enviar → REQUIERE_APROBACION_COORDINADOR (municipio restringido)")

        # Regla de uso < 50%: al Enviar, aunque el flete cumpla, sube a CONTROL
        # (mutación ANTES del historial/notificaciones, mismo patrón del municipio).
        request.estado = _aplicar_regla_uso_control(request.estado, doc_actual, "(enviar)")

        # ── Autorización con perfil REAL (baseusuarios), no el del frontend ──
        info_usuario = _resolver_usuario_estado(request.aprobado_por)
        perfil_real = info_usuario["perfil"]
        if request.estado == "APROBADO":
            # Desde PREAPROBADO (no requiere autorización) también aprueba ANALISTA;
            # desde REQUIERE_APROBACION_COORDINADOR sigue siendo COORDINADOR/CONTROL/ADMIN.
            permitidos_aprobar = PERFILES_APROBAR_PREAPROBADO if estado_anterior == "PREAPROBADO" else PERFILES_APROBAR
            if perfil_real not in permitidos_aprobar:
                if estado_anterior == "REQUIERE_APROBACION_COORDINADOR":
                    raise HTTPException(
                        status_code=403,
                        detail=f"Esta planilla requiere autorización (sobrecosto); su perfil ({perfil_real}) no puede aprobarla.",
                    )
                raise HTTPException(
                    status_code=403,
                    detail=f"Su perfil ({perfil_real}) no tiene permiso para aprobar planillas.",
                )
            if estado_anterior == "REQUIERE_APROBACION_CONTROL" and perfil_real not in PERFILES_APROBAR_CONTROL:
                raise HTTPException(
                    status_code=403,
                    detail=f"Esta planilla requiere aprobación de CONTROL; su perfil ({perfil_real}) no puede aprobarla.",
                )
        elif request.estado == "CREADO":
            permitidos = PERFILES_DEVOLVER if es_devolucion else PERFILES_REABRIR
            accion = "devolver planillas" if es_devolucion else "reabrir planillas"
            if perfil_real not in permitidos:
                raise HTTPException(
                    status_code=403,
                    detail=f"Su perfil ({perfil_real}) no tiene permiso para {accion}.",
                )
        else:
            # PREAPROBADO / REQUIERE_APROBACION_* (flujo "Enviar" del operativo)
            if perfil_real not in PERFILES_ENVIAR:
                raise HTTPException(
                    status_code=403,
                    detail=f"Su perfil ({perfil_real}) no tiene permiso para cambiar el estado de esta planilla.",
                )
        logger.info(f"[AUTORIZACION] {request.planilla}: {request.estado} por {info_usuario['usuario']} ({perfil_real})")

        # Si el estado cambió, agregar al historial
        if request.estado != estado_anterior:
            nuevo_historial = {
                "fecha": fecha_actual,
                "usuario": request.aprobado_por,
                "accion": "devolucion" if es_devolucion else "cambio_estado",
                "campos_modificados": [
                    {
                        "campo": "estado",
                        "valor_anterior": estado_anterior,
                        "valor_nuevo": request.estado
                    }
                ]
            }
            if es_devolucion:
                nuevo_historial["motivo"] = motivo
            # Observación opcional registrada al aprobar (queda en el historial del cambio)
            if request.estado == "APROBADO" and observacion_aprobacion:
                nuevo_historial["observacion_aprobacion"] = observacion_aprobacion
            historial_cambios.append(nuevo_historial)

            logger.info(f"[TRAZABILIDAD] Cambio de estado: {estado_anterior} → {request.estado} por {request.aprobado_por}")

            # Volver a CREADO es una reapertura de edición (analista/admin): no avisa a
            # analistas ni solicita autorización (esos avisos son solo al salir de CREADO).
            if request.estado != "CREADO":
                # Notificar a analistas si el cambio fue de CREADO a estado visible
                _notificar_analistas_cambio_estado(doc_actual, estado_anterior, request.estado)

                # Notificar a coordinadores/control si requiere su autorización
                _notificar_solicitud_autorizacion(doc_actual, request.estado)
            elif es_devolucion:
                # Devolución con motivo: avisar al operativo qué debe corregir.
                _notificar_devolucion_operativo(doc_actual, motivo)

        # Campos a actualizar
        campos_actualizar = {
            "estado": request.estado,
            "aprobado_por": request.aprobado_por,
            "fecha_aprobacion": fecha_actual if request.estado == "APROBADO" else None,
            "historial_cambios": historial_cambios
        }

        # Trazabilidad de la devolución (rechazo con motivo hacia el operativo).
        if es_devolucion:
            campos_actualizar["motivo_devolucion"] = motivo
            campos_actualizar["devuelto_por"] = request.aprobado_por
            campos_actualizar["fecha_devolucion"] = fecha_actual

        # Observación opcional de la aprobación: se guarda siempre que se apruebe
        # (vacía limpia una observación anterior, p.ej. tras reabrir y re-aprobar).
        if request.estado == "APROBADO":
            campos_actualizar["observacion_aprobacion"] = observacion_aprobacion or None

        # Registrar la fecha en que dejó de ser CREADO (visible para todos), sea cual sea
        # el estado destino (PREAPROBADO, REQUIERE_APROBACION_* o APROBADO). En otros
        # movimientos (p.ej. entre estados ya visibles) se conserva la existente.
        if doc_actual.get("estado") == "CREADO" and request.estado != "CREADO":
            campos_actualizar["fecha_preaprobado"] = fecha_actual
        elif request.estado == "CREADO":
            # Reapertura: la planilla vuelve a ser borrador del operativo (deja de ser
            # visible para todos), así que se limpia su fecha de visibilidad.
            campos_actualizar["fecha_preaprobado"] = None

        # Actualizar el documento
        resultado = coleccion_pedidos_medical.update_one(
            {"planilla": request.planilla},
            {"$set": campos_actualizar}
        )

        if resultado.matched_count == 0:
            logger.warning(f"No se encontró planilla: {request.planilla}")
            raise HTTPException(status_code=404, detail=f"Planilla {request.planilla} no encontrada en pedidos_medical")

        logger.info(f"Planilla {request.planilla} actualizada - Estado: {request.estado}")

        return {
            "mensaje": f"Planilla actualizada a estado {request.estado}",
            "planilla": request.planilla,
            "estado": request.estado,
            "estado_anterior": estado_anterior,
            "modified_count": resultado.modified_count
        }

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error al actualizar estado de planilla: {str(e)}")
        raise HTTPException(
            status_code=500,
            detail=f"Error al actualizar estado: {str(e)}"
        )


class EliminarPlanillaRequest(BaseModel):
    """Modelo para eliminar una planilla"""
    planilla: str
    usuario: str  # Usuario que elimina (trazabilidad)


@router.delete("/eliminar-planilla")
async def eliminar_planilla(request: EliminarPlanillaRequest):
    """
    Elimina una planilla de la colección pedidos_medical.
    Si es una planilla fusionada, también elimina las planillas originales marcadas como fusionada: true.
    Incluye trazabilidad de quién eliminó.
    """
    try:
        logger.info(f"=== ELIMINAR PLANILLA ===")
        logger.info(f"Planilla: {request.planilla}")
        logger.info(f"Usuario: {request.usuario}")

        # Verificar si existe la planilla
        doc_actual = coleccion_pedidos_medical.find_one({"planilla": request.planilla})
        if not doc_actual:
            logger.warning(f"[ELIMINAR PLANILLA] No se encontró planilla: {request.planilla}")
            raise HTTPException(status_code=404, detail=f"Planilla {request.planilla} no encontrada en pedidos_medical")

        # Verificar si es una planilla fusionada
        fusion_info = doc_actual.get("fusion_info")
        es_fusionada = fusion_info and fusion_info.get("es_fusionada") == True

        planillas_eliminadas = [request.planilla]

        # Si es una planilla fusionada, eliminar también las planillas originales marcadas como fusionada: true
        if es_fusionada:
            logger.info(f"[ELIMINAR PLANILLA] La planilla {request.planilla} es una fusión, eliminando originales también")

            # Buscar planillas originales marcadas como fusionada: true que apuntan a esta planilla
            planillas_originales_fusionadas = list(coleccion_pedidos_medical.find({
                "fusionada": True,
                "fusionada_en.planilla_fusionada": request.planilla
            }))

            logger.info(f"[ELIMINAR PLANILLA] Encontradas {len(planillas_originales_fusionadas)} planillas originales fusionadas")

            # Eliminar cada planilla original
            for doc_original in planillas_originales_fusionadas:
                planilla_original = doc_original.get("planilla")
                logger.info(f"[ELIMINAR PLANILLA] Eliminando planilla original fusionada: {planilla_original}")
                coleccion_pedidos_medical.delete_one({"planilla": planilla_original})
                planillas_eliminadas.append(planilla_original)

        # Eliminar la planilla principal
        resultado = coleccion_pedidos_medical.delete_one({"planilla": request.planilla})

        if resultado.deleted_count == 0:
            logger.warning(f"[ELIMINAR PLANILLA] No se pudo eliminar planilla: {request.planilla}")
            raise HTTPException(status_code=500, detail=f"No se pudo eliminar la planilla {request.planilla}")

        logger.info(f"[ELIMINAR PLANILLA] Planilla {request.planilla} eliminada por {request.usuario}")
        if es_fusionada:
            logger.info(f"[ELIMINAR PLANILLA] Total planillas eliminadas: {len(planillas_eliminadas)} - {planillas_eliminadas}")

        return {
            "mensaje": f"Planilla {request.planilla} eliminada exitosamente",
            "planilla": request.planilla,
            "deleted_count": resultado.deleted_count,
            "eliminado_por": request.usuario,
            "es_fusionada": es_fusionada,
            "planillas_eliminadas": planillas_eliminadas,
            "total_eliminadas": len(planillas_eliminadas)
        }

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error al eliminar planilla: {str(e)}")
        raise HTTPException(
            status_code=500,
            detail=f"Error al eliminar planilla: {str(e)}"
        )


def _mapear_tipo_vehiculo(tipo_vehiculo: str) -> str:
    """Mapea el tipo de vehículo interno al formato esperado por el sistema de transporte."""
    tipo_upper = tipo_vehiculo.upper() if tipo_vehiculo else ""
    if tipo_upper == "CARRY":
        return "CARRY"
    elif tipo_upper == "NHR":
        return "CAMIONETA"
    elif tipo_upper == "TURBO":
        return "TURBO"
    elif tipo_upper in {"NIES", "SENCILLO"}:
        return "SENCILLO"
    elif tipo_upper == "PATINETA":
        return "TRACTOCAMION"
    return tipo_vehiculo


def _repartir_flete(total_solicitado, piezas_list):
    """
    Reparte 'total_solicitado' entre las filas en proporción a sus piezas (cajas),
    usando división entera. La última fila absorbe el residuo de redondeo para que
    la suma de las partes sea EXACTAMENTE igual al total.
    Devuelve una lista de enteros del mismo len que piezas_list.
    """
    n = len(piezas_list)
    if n == 0:
        return []

    try:
        total = int(round(float(total_solicitado or 0)))
    except (TypeError, ValueError):
        total = 0

    piezas_int = []
    for p in piezas_list:
        try:
            piezas_int.append(int(round(float(p or 0))))
        except (TypeError, ValueError):
            piezas_int.append(0)

    total_piezas = sum(piezas_int)

    # Si no hay piezas para repartir, distribución equitativa con residuo en la última
    if total_piezas <= 0:
        base = total // n
        reparto = [base] * n
        reparto[-1] = total - base * (n - 1)
        return reparto

    reparto = []
    acumulado = 0
    for i in range(n - 1):
        parte = total * piezas_int[i] // total_piezas
        reparto.append(parte)
        acumulado += parte
    # La última fila absorbe el residuo para garantizar suma exacta
    reparto.append(total - acumulado)
    return reparto


def _consecutivo_original(datos_original, indice, consecutivo_fusionado):
    """
    Resuelve el consecutivo de una planilla original para la fila del Excel.
    1) datos_original['consecutivo'] si existe y no es vacío.
    2) Si no, deriva del consecutivo fusionado incrementando el sufijo alfabético
       por el índice (FUNZA-20260618-1A -> A=0, B=1, C=2...).
    3) Si el fusionado no termina en letra, lo usa tal cual y loggea warning.
    """
    cons = (datos_original or {}).get("consecutivo")
    if cons and str(cons).strip():
        return cons

    import re
    if consecutivo_fusionado:
        match = re.match(r"^(.*?)([A-Za-z]+)$", consecutivo_fusionado)
        if match:
            base = match.group(1)
            letra_base = match.group(2)[-1].upper()
            nueva_letra = chr(ord(letra_base) + indice)
            return f"{base}{nueva_letra}"
        logger.warning(
            f"Consecutivo fusionado '{consecutivo_fusionado}' sin sufijo alfabético; "
            f"se usará el mismo consecutivo para todas las filas de la fusión."
        )
    return consecutivo_fusionado or ""


def _normalizar_texto_simple(s):
    """Mayúsculas, sin tildes y espacios colapsados (para comparar nombres de cliente)."""
    import unicodedata
    if not s:
        return ""
    s = str(s).strip().upper()
    s = "".join(
        c for c in unicodedata.normalize("NFKD", s)
        if not unicodedata.combining(c)
    )
    return " ".join(s.split())


def _es_cliente_kabi(cliente_origen):
    """True si el cliente origen corresponde a FRESENIUS KABI (robusto a mayúsculas/tildes)."""
    return _normalizar_texto_simple(cliente_origen) == "FRESENIUS KABI"


def _expandir_fila_kabi(fila):
    """
    Para FRESENIUS KABI con registros_detalle: devuelve una SOLA fila (la original), con
    'Ubicación Descargue' = 'FKC_<Nombre>_<Cedula>' del PRIMER destinatario del detalle.
    Antes se generaba una fila por destinatario; ahora se colapsa a una sola fila para no
    repetir líneas en el Excel.
    Si ningún destinatario trae Nombre, la fila queda con Ubicación Descargue por divipolas.
    Para otros clientes (p.ej. FRESENIUS MEDICAL CARE) o sin detalle: devuelve [fila] sin cambios.
    Consume (pop) 'registros_detalle' de la fila para que no llegue al writer de Excel.
    """
    detalle = fila.pop("registros_detalle", None)
    if not _es_cliente_kabi(fila.get("cliente_origen")) or not detalle:
        return [fila]

    # Tomar el primer destinatario con Nombre no vacío.
    primer = None
    for item in detalle:
        nombre = (item.get("Nombre") or "").strip() if isinstance(item, dict) else ""
        if nombre:
            primer = item
            break

    if primer is not None:
        nombre = (primer.get("Nombre") or "").strip()
        cedula = (primer.get("Cedula") or "").strip()
        fila["ubicacion_descargue_override"] = f"FKC_{nombre}_{cedula}"
        logger.info(
            f"[EXPORTAR] KABI {fila.get('consecutivo', '')}: 1 fila con "
            f"Ubicación Descargue = FKC_{nombre}_{cedula} (primer destinatario)"
        )
    else:
        logger.info(
            f"[EXPORTAR] KABI {fila.get('consecutivo', '')}: 1 fila sin destinatario "
            f"con Nombre; Ubicación Descargue por divipolas."
        )

    return [fila]


def _expandir_doc_a_filas(doc):
    """
    Convierte un documento de pedidos_medical en una lista de 'filas lógicas' para el Excel.
    - Planilla NO fusionada (o sin datos_originales): devuelve 1 fila con los campos del doc.
    - Planilla fusionada: devuelve N filas (una por planilla original), con el Flete unidad
      (total_solicitado del doc fusionado) repartido proporcionalmente por piezas.
    Cada fila es un dict con los campos que _escribir_fila_planilla espera (kwargs).
    """
    fusion_info = doc.get("fusion_info") or {}
    es_fusionada = fusion_info.get("es_fusionada") is True
    datos_originales = fusion_info.get("datos_originales") or []

    # Caso normal: una sola fila con los datos del documento (comportamiento histórico)
    if not es_fusionada or not datos_originales:
        if es_fusionada and not datos_originales:
            logger.warning(
                f"Planilla {doc.get('planilla')} marcada como fusionada pero sin "
                f"datos_originales; se exporta como una sola fila."
            )
        return [{
            "consecutivo": doc.get("consecutivo", ""),
            "planilla": doc.get("planilla", ""),
            "regional_doc": doc.get("regional"),
            "municipio_destino": doc.get("municipio_destino", ""),
            "codigo_pedido": doc.get("codigo_pedido", ""),
            "cliente_origen": doc.get("cliente_origen", ""),
            "tipo_vehiculo": doc.get("tipo_veh_sicetac") or doc.get("tipo_vehiculo", ""),
            "piezas": doc.get("piezas", 0),
            "peso_real": doc.get("peso_real", 0),
            "peso_sicetac": doc.get("peso_sicetac", doc.get("peso_real", 0)),
            "flete_unidad": doc.get("total_solicitado", 0),
            "punto_adicional_val": doc.get("punto_adicional", 0),
            "requiere_descargue_val": doc.get("requiere_descargue", 0),
            "registros_detalle": doc.get("registros_detalle", []),
            "ahorro": doc.get("ahorro", 0),
            "observacion_ahorro": doc.get("observacion", ""),
        }]

    # Caso fusionado: repartir el flete total proporcionalmente por piezas (cajas)
    consecutivo_fusionado = doc.get("consecutivo", "")
    total_flete = doc.get("total_solicitado", 0)

    piezas_list = []
    for d in datos_originales:
        try:
            piezas_list.append(int(round(float(d.get("piezas", 0) or 0))))
        except (TypeError, ValueError):
            piezas_list.append(0)

    reparto = _repartir_flete(total_flete, piezas_list)

    logger.info(
        f"[EXPORTAR] Planilla fusionada {doc.get('planilla')} -> {len(datos_originales)} filas, "
        f"flete total {total_flete} repartido {reparto} según piezas {piezas_list}"
    )

    filas = []
    for i, d in enumerate(datos_originales):
        # tipo_vehiculo: TODAS las filas del fusionado usan el tipo SICETAC del vehículo
        # fusionado (el real del camión); cae al original y luego al tipo interno si faltan.
        # placa: se replica del doc fusionado si el original no la trae.
        tipo_veh = (doc.get("tipo_veh_sicetac") or d.get("tipo_veh_sicetac")
                    or doc.get("tipo_vehiculo") or d.get("tipo_vehiculo", ""))
        placa_val = d.get("placa")
        if placa_val is None:
            placa_val = doc.get("placa", "")
        filas.append({
            "consecutivo": _consecutivo_original(d, i, consecutivo_fusionado),
            "planilla": d.get("planilla") or doc.get("planilla", ""),
            "regional_doc": d.get("regional") or doc.get("regional"),
            "municipio_destino": d.get("municipio_destino", ""),
            "codigo_pedido": d.get("codigo_pedido", ""),
            "cliente_origen": d.get("cliente_origen", ""),
            "tipo_vehiculo": tipo_veh,
            "piezas": d.get("piezas", 0),
            "peso_real": d.get("peso_real", 0),
            "peso_sicetac": d.get("peso_sicetac", d.get("peso_real", 0)),
            "flete_unidad": reparto[i] if i < len(reparto) else 0,
            "punto_adicional_val": d.get("punto_adicional", 0),
            "requiere_descargue_val": d.get("requiere_descargue", 0),
            "registros_detalle": d.get("registros_detalle", []),
            "ahorro": doc.get("ahorro", 0) if i == 0 else 0,
            "observacion_ahorro": doc.get("observacion", "") if i == 0 else "",
        })
    return filas


def _norm_clave_destino(s):
    """Normaliza un texto a MAYÚSCULAS ASCII para comparación robusta a encoding/mojibake.
    Quita Ñ/ñ y secuencias corruptas (U+FFFD, 'ï¿½') de forma CONSISTENTE, y conserva la
    base de las vocales con tilde (Á->A, É->E), para que 'EL PEÑON', 'EL PE�ON' y
    'EL PEï¿½ON' coincidan con la misma clave."""
    import unicodedata
    if not s:
        return ""
    s = str(s)
    # Quitar Ñ/ñ y mojibake típicos de Ñ para que coincidan entre sí (sin dejar 'N').
    for _bad in ("Ñ", "ñ", "�", "ï¿½"):
        s = s.replace(_bad, "")
    # Las tildes de vocales sí se conservan como base (Á->A, É->E).
    s = unicodedata.normalize("NFKD", s)
    s = s.encode("ascii", "ignore").decode("ascii")
    return " ".join(s.split()).upper()


# Homologación de destinos para el Excel de aprobados (hoja "plantilla").
# Si el municipio de destino coincide con una clave se reemplaza por el valor al escribir
# la columna "Destino". La comparación es ROBUSTA a encoding/mojibake: se normaliza a
# ASCII (sin tildes, Ñ ni caracteres corruptos) antes de buscar, así "EL PEÑON",
# "EL PEï¿½ON" o cualquier variante con la Ñ dañada coinciden con la misma clave.
# Agregar aquí los renombrados que se vayan requiriendo homologar.
DESTINOS_RENOMBRAR_EXCEL = {
    "SANTIAGO DE CALI": "CALI",
    "RIONEGRO": "RIONEGRO ANT.",
    "LA UNION": "LA UNION ANT.",
    "BOGOTA": "BOGOTA D.C.",
    "IBAGUE": "IBAGUE TOLIMA",
    "BRUSELAS": "BRUSELAS PITALITO HUILA",
    "SANTA BARBARA": "SANTA BARBARA ANT.",
    "EL PEÑON": "EL PEÑON C/MARCA",
    "CALDAS": "CALDAS ANT.",
    "DISTRITO ESPECIAL, INDUST": "BARRANQUILLA",
    "DISTRITO TURISTICO Y CULTURAL": "CARTAGENA",
    "DISTRITO TURISTICO,CULTURAL E": "SANTA MARTA",
    "DISTRITO TURISTICO,CULTUR": "SANTA MARTA",
    "DISTRITO TURISTICO Y CULT": "CARTAGENA",
    "FLORIDABLANCA": "FLORIDA BLANCA",
    "DOSQUEBRADAS": "DOS QUEBRADAS",
    "SOACHA": "SOACHA CUND",
    "VILLA DE LEYVA": "VILLA DE  LEIVA",
    "UBATE": "VILLA DE SAN DIEGO DE UBATE",
    "PUERTO BERRIO": "PTO. BERRIO",
    "PUERTO BOYACA": "PTO. BOYACA",
    "SAN ANDRES DE CUERQUIA": "SAN ANDRES DE Q.",
    "FLORENCIA": "FLORENCIA CAQUETA",
    "SAN JOSE DE CUCUTA": "CUCUTA",
    "CONCORDIA": "CONCORDIA ANT.",
    "SANTA MARTA MAG": "SANTA MARTA",
    "JERICO": "JERICO ANT.",
    "SAN JOSE DEL FRAGUA": "SAN JOSE DE FRAGUA",
    "SAN CARLOS DE GUAROA": "SAN CARLOS GUAROA",
    "TOLU VIEJO": "TOLUVIEJO",
    "VALLE DE SAN JUAN": "VALLE DE S JUAN",
    "DOSQUEBRADAS RISARALDA": "DOS QUEBRADAS",
    "VISTAHERMOSA": "VISTA HERMOSA",
    "GUAMAL": "GUAMAL MAGDALENA",
    "PUERTO LIBERTADOR": "PTO. LIBERTADOR",
    "BARRANQUILLA ATL": "BARRANQUILLA"
}

# Versión del mapa con claves normalizadas a ASCII para el lookup.
DESTINOS_RENOMBRAR_EXCEL_NORM = {
    _norm_clave_destino(k): v for k, v in DESTINOS_RENOMBRAR_EXCEL.items()
}


def _renombrar_destino_excel(destino):
    """Reemplaza el nombre del destino por su forma homologada para el Excel de aprobados."""
    if not destino:
        return destino
    return DESTINOS_RENOMBRAR_EXCEL_NORM.get(_norm_clave_destino(destino), destino)


def _escribir_fila_planilla(
    ws, row_num, *,
    consecutivo, regional_doc, municipio_destino, codigo_pedido,
    cliente_origen, tipo_vehiculo, piezas, peso_real,
    flete_unidad, punto_adicional_val, requiere_descargue_val,
    regional_usuario, divipolas_lookup, divipolas_por_poblacion,
    mapear_tipo_vehiculo, thin_border,
    ubicacion_descargue_override=None, peso_sicetac=None, fill=None,
    ahorro=0, observacion_ahorro="", planilla="",
):
    """
    Escribe una fila de planilla en la hoja Excel y devuelve row_num + 1.
    Recibe los campos ya resueltos (de un doc normal o de un datos_original expandido).
    """
    # Regional del documento con fallback a la regional del usuario
    regional_doc = regional_doc or regional_usuario

    # Origen: reemplazar la regional por el municipio real de la bodega de origen.
    # OJO: `regional` se guarda en Mongo como nombre de bodega (JUAN MINA/YUMBO/...),
    # no como nombre de regional, por eso se mapean ambas formas (docs nuevos y viejos).
    _origen_map = {
        "BARRANQUILLA": "JUAN MINA BARRANQUILLA ATLANTICO",
        "JUAN MINA": "JUAN MINA BARRANQUILLA ATLANTICO",
        "CALI": "YUMBO",
        "YUMBO": "YUMBO",
    }
    origen = _origen_map.get(str(regional_doc).upper().strip(), regional_doc)

    # Tipo de viaje: Urbano si origen == destino, Nacional si son diferentes
    tipo_viaje = "URBANO" if str(regional_doc).upper() == str(municipio_destino).upper() else "NACIONAL"

    # Observación: número(s) de planilla Siscore (antes iba "DN <codigo_pedido>";
    # pedido del negocio: la observación debe referenciar la planilla).
    observacion = f"DN {planilla}" if planilla else "DN"

    # Límites de longitud del formato de carga: cortar al máximo permitido por columna.
    #   - Observación: 300 caracteres
    #   - Pedido cliente y Guía: 100 caracteres
    observacion = str(observacion)[:300]
    pedido_cliente = str(codigo_pedido)[:100] if codigo_pedido else codigo_pedido

    # CENTRO COSTO: Regional + "CARGA MASIVA OPERACIONES CARGA" + Cliente Origen.
    # Como `regional` se guarda como bodega (JUAN MINA), se normaliza al nombre de la
    # regional (BARRANQUILLA) para que el centro de costo salga con la ciudad.
    _regional_cc_map = {
        "JUAN MINA": "BARRANQUILLA",
    }
    regional_cc = _regional_cc_map.get(str(regional_doc).upper().strip(), regional_doc)
    centro_costo = f"{regional_cc} CARGA MASIVA OPERACIONES CARGA {cliente_origen}"

    # Toneladas: Peso SICETAC / 1000 con 2 decimales (con fallback a peso real)
    peso_para_toneladas = peso_sicetac if peso_sicetac else peso_real
    try:
        peso_num = float(peso_para_toneladas) if peso_para_toneladas else 0
        toneladas = round(peso_num / 1000, 2)
    except (TypeError, ValueError):
        toneladas = 0

    # Valor unitario:
    # - FRESENIUS MEDICAL CARE: Piezas * 17000
    # - Otros clientes: Flete unidad / 0.7 (el flete representa el 70% del valor unitario)
    es_fmc = _normalizar_texto_simple(cliente_origen) == "FRESENIUS MEDICAL CARE"
    try:
        if es_fmc:
            piezas_num = int(piezas) if piezas else 0
            valor_unitario = piezas_num * 17000
        else:
            flete_num = float(flete_unidad) if flete_unidad else 0
            valor_unitario = round(flete_num / 0.7) if flete_num else 0
    except (TypeError, ValueError):
        valor_unitario = 0

    # Producto: MEDICAMENTOS... para FRESENIUS MEDICAL CARE y FRESENIUS KABI; VARIOS para los demás.
    producto = (
        "MEDICAMENTOS (CON EXCLUSION DE LOS PRODUCTOS DE LAS PARTIDAS 3002;  30"
        if (es_fmc or _es_cliente_kabi(cliente_origen))
        else "VARIOS"
    )

    # PUNTO ADICIONAL / CARGUE-DESCARGUE (banderas informativas)
    # Ambos van siempre en 0 en el Excel (por definición del formato de carga).
    punto_adicional = 0
    cargue_descargue = 0

    # Ubicación y dirección de descargue desde la colección divipolas.
    # Si hay override (filas duplicadas de FRESENIUS KABI), 'Ubicación Descargue' toma ese valor;
    # 'Direccion Descargue' siempre es el lookup divipolas (igual en todas las filas).
    ubicacion_lookup = ""
    direccion_lookup = ""
    if municipio_destino:
        lookup = divipolas_lookup.get(str(municipio_destino).strip())
        if not lookup:
            lookup = divipolas_por_poblacion.get(str(municipio_destino).strip().upper())
        if lookup:
            ubicacion_lookup = lookup.get("ubicacion_descargue", "")
            direccion_lookup = lookup.get("direccion_descargue", "")
    ubicacion_descargue = ubicacion_descargue_override if ubicacion_descargue_override else ubicacion_lookup
    direccion_descargue = direccion_lookup

    # Ubicación y dirección de cargue según regional
    _cargue_map = {
        "FUNZA":        ("BODEGA INTEGRA FUNZA",    "FUNZA"),
        "GIRARDOTA":    ("BODEGA INTEGRA GIRARDOTA",   "parque industrial del norte bodega 119"),
        "MEDELLIN":     ("BODEGA INTEGRA GIRARDOTA",   "parque industrial del norte bodega 119"),  # alias bodega GIRARDOTA (analista guarda 'MEDELLIN')
        "BARRANQUILLA": ("BODEGA  INTEGRA JUAN MINA",      "JUAN MINA"),
        "JUAN MINA":       ("BODEGA INTEGRA JUAN MINA",      "JUAN MINA"),      # alias bodega (operativo guarda 'JUAN MINA')
        "CALI":         ("BODEGA INTEGRA YUMBO",       "Carrera 31 a #15-320"),
        "YUMBO":        ("BODEGA INTEGRA YUMBO",       "Carrera 31 a #15-320"),  # alias bodega (operativo guarda 'YUMBO')
        "BUCARAMANGA":  ("BODEGA INTEGRA BUCARAMANGA", "Parque industrial provincia de soto 1"),
    }
    _cargue = _cargue_map.get(
        str(regional_doc).upper().strip(),
        ("FME_BODEGA_INTEGRA_FUNZA", "PARQUE INDUSTRIAL SAN DIEGO")
    )
    ubicacion_cargue = _cargue[0]
    direccion_cargue = _cargue[1]

    # SEGURO: siempre 0 en el Excel (desde 2026-09-09). El seguro de FRESENIUS KABI
    # se registra por fuera (Vulcano/TMS); antes salía 6000 fijo para KABI.
    seguro = 0

    datos = [
        consecutivo,                                      # Consecutivo
        tipo_viaje,                                       # Tipo de viaje
        "MASIVO",                                         # Linea de negocio
        "PENDIENTE",                                      # Estado
        observacion,                                      # Observación
        CLIENTE_A_NIT.get(str(cliente_origen).upper().strip(), cliente_origen),  # Cliente
        origen,                                           # Origen
        _renombrar_destino_excel(municipio_destino),      # Destino (homologado, ej. SANTIAGO DE CALI -> CALI)
        pedido_cliente,                                   # Pedido cliente (máx. 100)
        pedido_cliente,                                   # Guía (máx. 100)
        centro_costo,                                     # CENTRO COSTO
        ubicacion_cargue,                                 # Ubicacion Cargue
        direccion_cargue,                                 # Direccion cargue
        ubicacion_descargue,                              # Ubicacion Descargue
        direccion_descargue,                              # Direccion Descargue
        producto,                                        # Producto
        "NORMAL",                                         # Naturaleza
        mapear_tipo_vehiculo(tipo_vehiculo),              # Tipo de vehiculo
        "VEHICULOS",                                      # unidad
        1,                                                # Cantidad (siempre 1)
        "PAQUETES",                                       # Tipo embalaje
        toneladas,                                        # Toneladas
        flete_unidad,                                     # Flete unidad
        punto_adicional,                                  # PUNTO ADICIONAL
        cargue_descargue,                                 # CARGUE-DESCARGUE PER JURIDICA
        seguro,                                           # SEGURO
        "CUPO",                                           # Tipo pago
        0,                                                # Tolerancia
        0,                                                # Vlr hora STBY
        0,                                                # Vlr Declar Mercancia
        1,                                                # Aprobar Poliza
        "CUPO",                                           # Flete por
        valor_unitario,                                   # Valor unitario
        1,                                                # Aprobar cupo credito
        1,                                                # Aprobar rentabilidad
        "FURGON",                                         # Otras caracteristicas
        1,                                                # REMESAS
        1,                                                # REMISION DEL CLIENTE
        1,                                                # GUIA DE TRANSPORTE
        1,                                                # MANIFIESTO
        ahorro if ahorro else 0,                          # Ahorro
        (observacion_ahorro or "")[:300]                  # Observación Ahorro
    ]

    # Formatos numéricos por columna (índice 1-based dentro de `datos`).
    # 22 = Toneladas: siempre 2 decimales (ej. 5.00, 12.30). Si se reordena `datos`,
    # ajustar este índice (coincide con la posición de "Toneladas" en el header `columnas`).
    formatos_columna = {22: '0.00'}
    for col_idx, valor in enumerate(datos, 1):
        cell = ws.cell(row=row_num, column=col_idx, value=valor)
        cell.border = thin_border
        if fill is not None:
            cell.fill = fill
        if col_idx in formatos_columna:
            cell.number_format = formatos_columna[col_idx]

    return row_num + 1


class ExportarPlanillasExcelRequest(BaseModel):
    """Modelo para exportar planillas a Excel"""
    planillas: List[str]
    perfil: str
    centro_distribucion: Optional[str] = None


@router.post("/exportar-planillas-excel")
async def exportar_planillas_excel(request: ExportarPlanillasExcelRequest):
    """
    Exporta planillas a Excel con formato para sistema de transporte.
    Filtra por regional si el perfil es OPERATIVO.
    """
    try:
        from fastapi.responses import Response
        from openpyxl import Workbook
        from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
        from datetime import datetime
        import io

        logger.info(f"=== EXPORTAR PLANILLAS EXCEL ===")
        logger.info(f"Perfil: {request.perfil}")
        logger.info(f"Centro distribución: {request.centro_distribucion}")
        logger.info(f"Planillas solicitadas: {len(request.planillas)}")

        # Consultar planillas de MongoDB - SOLO APROBADAS
        consulta = {
            "planilla": {"$in": request.planillas},
            "estado": "APROBADO"
        }

        # Si es OPERATIVO, filtrar por regional
        if request.perfil == "OPERATIVO" and request.centro_distribucion:
            _aplicar_filtro_regional_operativo(consulta, request.centro_distribucion)

        planillas_db = list(coleccion_pedidos_medical.find(consulta))

        logger.info(f"Planillas encontradas en BD: {len(planillas_db)}")

        if not planillas_db:
            raise HTTPException(status_code=404, detail="No hay planillas aprobadas para exportar con los criterios indicados")

        # Crear workbook y worksheet
        wb = Workbook()
        ws = wb.active
        ws.title = "plantilla"

        # Definir columnas NUEVO FORMATO
        columnas = [
            "Consecutivo", "Tipo de viaje", "Linea de negocio", "Estado", "Observación",
            "Cliente", "Origen", "Destino", "Pedido cliente", "Guia", "CENTRO COSTO",
            "Ubicación Cargue", "Direccion cargue", "Ubicación Descargue", "Direccion Descargue",
            "Producto", "Naturaleza", "Tipo de vehiculo", "unidad", "Cantidad", "Tipo embalaje",
            "Toneladas", "Flete unidad", "PUNTO ADICIONAL", "CARGUE-DESCARGUE PER JURIDICA",
            "SEGURO", "Tipo pago", "Tolerancia", "Vlr hora STBY", "Vlr Declar Mercancia",
            "Aprobar Poliza", "Flete por", "Valor unitario", "Aprobar cupo credito",
            "Aprobar rentabilidad", "Otras caracteristicas", "REMESAS", "REMISION DEL CLIENTE",
            "GUIA DE TRANSPORTE", "MANIFIESTO",
            "Ahorro", "Observación Ahorro"
        ]

        # Estilos
        header_font = Font(bold=True, color="FFFFFF")
        header_fill = PatternFill(start_color="004d40", end_color="004d40", fill_type="solid")
        header_alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
        thin_border = Border(
            left=Side(style='thin'),
            right=Side(style='thin'),
            top=Side(style='thin'),
            bottom=Side(style='thin')
        )

        # Escribir cabeceras
        for col_idx, columna in enumerate(columnas, 1):
            cell = ws.cell(row=1, column=col_idx, value=columna)
            cell.font = header_font
            cell.fill = header_fill
            cell.alignment = header_alignment
            cell.border = thin_border

        # Ajustar ancho de columnas NUEVO FORMATO
        column_widths = {
            'A': 20, 'B': 15, 'C': 15, 'D': 12, 'E': 40, 'F': 15, 'G': 20,
            'H': 20, 'I': 25, 'J': 20, 'K': 25, 'L': 25, 'M': 15, 'N': 12,
            'O': 15, 'P': 12, 'Q': 15, 'R': 18, 'S': 12, 'T': 12, 'U': 15,
            'V': 15, 'W': 12, 'X': 20, 'Y': 25, 'Z': 15, 'AA': 12, 'AB': 12,
            'AC': 12, 'AD': 15, 'AE': 15, 'AF': 15, 'AG': 12, 'AH': 12, 'AI': 15,
            'AJ': 12, 'AK': 20, 'AL': 20, 'AM': 12, 'AN': 20, 'AO': 15, 'AP': 40,
            'AQ': 20, 'AR': 18
        }
        for col, width in column_widths.items():
            ws.column_dimensions[col].width = width

        # Regional del usuario
        regional_usuario = request.centro_distribucion or "FUNZA"

        # Pre-cargar divipolas para lookup de ubicación y dirección de descargue
        divipolas_lookup = {}
        for div_doc in coleccion_divipolas.find():
            divipolas_lookup[div_doc.get("divipola", "")] = {
                "ubicacion_descargue": div_doc.get("ubicacion_descargue", ""),
                "direccion_descargue": div_doc.get("direccion_descargue", ""),
            }
        # También indexar por nombre de población (normalizado)
        divipolas_por_poblacion = {}
        for div_doc in coleccion_divipolas.find():
            pob = div_doc.get("poblacion", "").strip().upper()
            if pob and pob not in divipolas_por_poblacion:
                divipolas_por_poblacion[pob] = {
                    "ubicacion_descargue": div_doc.get("ubicacion_descargue", ""),
                    "direccion_descargue": div_doc.get("direccion_descargue", ""),
                }

        # Paleta ÚNICA de colores: CADA planilla (o fusión completa) recibe su propio
        # color; todas las filas que genera (las expandidas de una fusión y las
        # duplicadas por destinatario de FRESENIUS KABI) comparten ese mismo color.
        # Tonos pastel para mantener legible el texto en negro.
        _fills_grupo = [
            PatternFill(start_color=c, end_color=c, fill_type="solid")
            for c in ("FFF2CC", "E2EFDA", "DDEBF7", "FCE4D6",
                      "E6E0F0", "D9F2E6", "D6EAF8", "FDE9D9")
        ]
        idx_grupo = 0  # avanza por cada planilla/fusión

        # Escribir datos NUEVO FORMATO
        row_num = 2
        for doc in planillas_db:
            # Un color por planilla (toda la fusión y sus filas derivadas lo comparten).
            fill_grupo = _fills_grupo[idx_grupo % len(_fills_grupo)]
            idx_grupo += 1
            try:
                # Una planilla FUSIONADA se "expande" en N filas (una por planilla original),
                # repartiendo el Flete unidad (total_solicitado) proporcionalmente por piezas.
                # Una planilla normal produce 1 fila (comportamiento histórico).
                for fila_base in _expandir_doc_a_filas(doc):
                    # FRESENIUS KABI: además, duplica filas por destinatario (FKC_Nombre_Cedula)
                    for fila in _expandir_fila_kabi(fila_base):
                        row_num = _escribir_fila_planilla(
                            ws, row_num,
                            regional_usuario=regional_usuario,
                            divipolas_lookup=divipolas_lookup,
                            divipolas_por_poblacion=divipolas_por_poblacion,
                            mapear_tipo_vehiculo=_mapear_tipo_vehiculo,
                            thin_border=thin_border,
                            fill=fill_grupo,
                            **fila,
                        )
            except Exception as e:
                logger.error(f"Error procesando planilla {doc.get('planilla', 'desconocido')}: {str(e)}")
                continue  # Saltar esta fila y continuar con la siguiente

        # Guardar en memoria
        output = io.BytesIO()
        wb.save(output)
        output.seek(0)

        logger.info(f"Excel generado con {row_num - 1} filas de datos")

        # Retornar archivo
        return Response(
            content=output.read(),
            media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            headers={
                "Content-Disposition": f"attachment; filename=planillas_{datetime.now().strftime('%Y%m%d_%H%M%S')}.xlsx"
            }
        )

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error al exportar Excel: {str(e)}")
        raise HTTPException(
            status_code=500,
            detail=f"Error al exportar Excel: {str(e)}"
        )


class ExportarDetalleRequest(BaseModel):
    """Modelo para exportar el DETALLE completo de planillas a Excel (una fila por planilla)."""
    planillas: List[str]
    perfil: str
    centro_distribucion: Optional[str] = None


def _fmt_fecha_col(fecha) -> str:
    """Formatea una fecha Mongo (datetime UTC naive) a hora Colombia (UTC-5) 'YYYY-MM-DD HH:MM'."""
    if not fecha:
        return ""
    try:
        if isinstance(fecha, datetime):
            return (fecha - timedelta(hours=5)).strftime("%Y-%m-%d %H:%M")
        return str(fecha)
    except Exception:
        return str(fecha)


def _val_recargo_detalle(v, fallback: int):
    """Normaliza un recargo: número tal cual; booleano/string legacy -> fallback; resto 0."""
    if isinstance(v, bool):
        return fallback if v else 0
    if isinstance(v, (int, float)):
        return v
    if isinstance(v, str) and v.strip().upper() in ("SI", "TRUE", "1", "YES"):
        return fallback
    return 0


def _prorratear_total_multiplos_50(total, piezas: list) -> list:
    """Reparte 'total' entre las partes según el peso de 'piezas' (proporcional),
    de modo que cada parte sea MÚLTIPLO DE 50 en lo posible y la suma de todas
    sea EXACTAMENTE 'total'.

    Método del mayor resto sobre múltiplos de 50:
      1. Parte cruda proporcional de cada original.
      2. Se baja cada parte al múltiplo de 50 inmediatamente inferior.
      3. El remanente se reparte en bloques de 50 a los originales con mayor
         resto fraccionario (uno por cabeza hasta agotar los bloques enteros).
      4. Si 'total' no es múltiplo de 50, queda un resto < 50 imposible de
         repartir como múltiplo; se suma a UNA sola parte para que la suma sea
         exacta (ese único valor no será múltiplo de 50). La prioridad es que la
         suma coincida con el total.

    Si no hay piezas para repartir (suma 0), devuelve ceros (no se puede prorratear).
    """
    n = len(piezas)
    if not total or n == 0:
        return [0] * n
    suma_piezas = sum(piezas)
    if suma_piezas <= 0:
        return [0] * n

    raw = [total * p / suma_piezas for p in piezas]                 # 1) crudo proporcional
    base = [(int(r) // 50) * 50 for r in raw]                       # 2) múltiplo de 50 inferior
    resto = [r - b for r, b in zip(raw, base)]                      # 3) resto fraccionario

    remaining = total - sum(base)
    orden = sorted(range(n), key=lambda i: resto[i], reverse=True)  # mayor resto primero
    k = 0
    while remaining >= 50:                                          # repartir bloques de 50
        base[orden[k % n]] += 50
        remaining -= 50
        k += 1
    if remaining > 0:                                               # 4) resto no múltiplo de 50
        base[orden[0]] += remaining

    return base


def _valores_detalle(obj: dict, fusion_consecutivo: Optional[str] = None, total_override: Optional[float] = None) -> list:
    """Arma la lista de valores (en orden de cabeceras) para una fila de detalle.
    Funciona igual para un doc top-level o para un original embebido en una fusión
    (los campos que el embebido no tenga quedarán vacíos). Si se pasa total_override,
    se usa ese valor para 'Total solicitado' (prorrateo de la fusión por cajas)."""
    total_sol = total_override if total_override is not None else (obj.get("total_solicitado") or 0)

    def _num(campo):
        v = obj.get(campo)
        return v if isinstance(v, (int, float)) else ("" if v is None else v)

    return [
        fusion_consecutivo or "",
        obj.get("consecutivo") or "",
        obj.get("consecutivo_base") or "",
        obj.get("planilla") or "",
        obj.get("regional") or "",
        obj.get("cliente_origen") or "",
        obj.get("ruta") or "",
        obj.get("municipio_destino") or "",
        obj.get("departamento_destino") or "",
        obj.get("municipios_destino_lista") or "",
        obj.get("codigo_pedido") or "",
        _num("cantidad_pedidos"),
        _num("piezas"),
        _num("peso_real"),
        _num("peso_sicetac"),
        obj.get("tipo_veh_sicetac") or "",
        obj.get("placa") or "",
        total_sol,
    ]


@router.post("/exportar-planillas-detalle-excel")
async def exportar_planillas_detalle_excel(request: ExportarDetalleRequest):
    """
    Exporta un Excel de DETALLE completo de las planillas indicadas: una fila por
    planilla/consecutivo con TODOS los campos disponibles (operación, carga, tarifas,
    recargos, fechas, trazabilidad, fusión/división). Al igual que exportar-planillas-excel,
    SOLO exporta las planillas con estado APROBADO. Solo ADMIN/ANALISTA (validar en frontend).
    """
    try:
        if not request.planillas:
            raise HTTPException(status_code=400, detail="planillas es obligatorio")

        # Consultar planillas de MongoDB - SOLO APROBADAS (igual que exportar-planillas-excel)
        consulta = {
            "planilla": {"$in": request.planillas},
            "estado": "APROBADO"
        }
        if request.perfil == "OPERATIVO" and request.centro_distribucion:
            _aplicar_filtro_regional_operativo(consulta, request.centro_distribucion)

        docs = list(coleccion_pedidos_medical.find(consulta).sort("fecha_creacion", -1))
        if not docs:
            raise HTTPException(
                status_code=404,
                detail="No hay planillas aprobadas para exportar con los criterios indicados"
            )

        from openpyxl import Workbook
        from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
        from openpyxl.utils import get_column_letter
        from fastapi.responses import Response
        import io

        wb = Workbook()
        ws = wb.active
        ws.title = "Detalle Planillas"

        cabeceras = [
            "Fusión (consecutivo)",
            "Consecutivo", "Consecutivo base", "Planilla",
            "Regional", "Cliente origen", "Ruta",
            "Municipio principal", "Departamento destino",
            "Todos los municipios", "Códigos pedido", "Cant. pedidos",
            "Piezas", "Peso real (kg)", "Peso SICETAC (kg)",
            "Vehículo SICETAC", "Placa",
            "Total solicitado",
        ]

        header_fill = PatternFill(start_color="004d40", end_color="004d40", fill_type="solid")
        header_font = Font(bold=True, color="FFFFFF", size=10)
        header_align = Alignment(horizontal="center", vertical="center", wrap_text=True)
        thin = Side(style="thin", color="CCCCCC")
        border = Border(left=thin, right=thin, top=thin, bottom=thin)

        for col_idx, header in enumerate(cabeceras, 1):
            cell = ws.cell(row=1, column=col_idx, value=header)
            cell.fill = header_fill
            cell.font = header_font
            cell.alignment = header_align
            cell.border = border

        # Paleta ÚNICA de colores: CADA planilla (o fusión completa) recibe su
        # propio color. Las filas de una misma fusión comparten ese color; los
        # grupos alternan tonos para que dos consecutivos nunca se confundan.
        # Tonos pastel para mantener legible el texto en negro.
        _fills_grupo = [
            PatternFill(start_color=c, end_color=c, fill_type="solid")
            for c in ("FFF2CC", "E2EFDA", "DDEBF7", "FCE4D6",
                      "E6E0F0", "D9F2E6", "D6EAF8", "FDE9D9")
        ]
        idx_grupo = 0  # avanza por cada grupo (planilla individual o fusión completa)

        fila = 2
        for doc in docs:
            fusion_info = doc.get("fusion_info") or {}
            originales = fusion_info.get("datos_originales") or []
            es_fusion = bool(fusion_info.get("es_fusionada") and originales)
            if es_fusion:
                # DIVIDIR la fusión: una fila por cada planilla original, indicando a
                # qué consecutivo de fusión pertenece (para no perder la trazabilidad).
                consecutivo_fusion = doc.get("consecutivo") or doc.get("planilla") or ""
                # Prorratear el Total solicitado de la fusión entre los originales según
                # sus cajas (piezas). La última parte absorbe el remanente para que la
                # suma de las partes coincida exactamente con el total de la fusión.
                total_fusion = doc.get("total_solicitado") or 0
                piezas_orig = [(o.get("piezas") or 0) for o in originales]
                # Prorratear el Total solicitado de la fusión entre los originales
                # según sus cajas (piezas), en MÚLTIPLOS DE 50, de modo que la suma
                # de las partes coincida EXACTAMENTE con el total de la fusión.
                partes = _prorratear_total_multiplos_50(total_fusion, piezas_orig)
                objetos = [(o, consecutivo_fusion, parte)
                           for o, parte in zip(originales, partes)]
            else:
                objetos = [(doc, None, None)]  # None = usar el total del propio documento
            # Un color por grupo: todas las filas de la planilla o de la fusión lo comparten.
            fill_grupo = _fills_grupo[idx_grupo % len(_fills_grupo)]
            idx_grupo += 1

            for obj, consecutivo_fusion, total_override in objetos:
                valores = _valores_detalle(obj, fusion_consecutivo=consecutivo_fusion, total_override=total_override)
                for col_idx, valor in enumerate(valores, 1):
                    cell = ws.cell(row=fila, column=col_idx, value=valor)
                    cell.border = border
                    cell.alignment = Alignment(vertical="top", wrap_text=False)
                    cell.fill = fill_grupo
                fila += 1

        # Anchos de columna auto-ajustados (topeados) para legibilidad.
        for col_idx in range(1, len(cabeceras) + 1):
            max_len = len(str(cabeceras[col_idx - 1]))
            for r in range(2, fila):
                v = ws.cell(row=r, column=col_idx).value
                if v is not None:
                    max_len = max(max_len, min(len(str(v)), 55))
            ws.column_dimensions[get_column_letter(col_idx)].width = min(max_len + 2, 52)

        ws.freeze_panes = "A2"  # Congelar la fila de cabeceras.

        output = io.BytesIO()
        wb.save(output)
        output.seek(0)

        logger.info(f"[DETALLE EXCEL] Generado con {fila - 2} planillas")

        return Response(
            content=output.read(),
            media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            headers={
                "Content-Disposition": f"attachment; filename=detalle_planillas_{datetime.now().strftime('%Y%m%d_%H%M%S')}.xlsx"
            }
        )

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error al exportar Excel de detalle: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Error al exportar Excel de detalle: {str(e)}")


# ============= ENDPOINTS HISTÓRICO PEDIDOS =============

# Campos de actor de una planilla cuyos usernames se resuelven a nombre legible.
_CAMPOS_USUARIO_TRAZABILIDAD = (
    "usuario_registro", "usuario_solicitud_autorizacion", "usuario_modificacion",
    "aprobado_por", "devuelto_por", "usuario_pedido_vulcano",
)


def _resolver_nombres_trazabilidad(docs):
    """
    Enriquece IN-PLACE una lista de documentos de planilla con los nombres legibles
    (baseusuarios) de sus actores: agrega `<campo>_nombre` por cada campo de
    `_CAMPOS_USUARIO_TRAZABILIDAD` y `usuario_nombre` en cada entrada de
    `historial_cambios`. Una sola consulta $in por llamada; si el usuario no
    existe, el campo queda con el username tal cual (fallback). No escribe en Mongo.
    Lo usan `GET /historico` y `GET /obtener-resultados-recientes` (modal de
    trazabilidad del frontend).
    """
    todos_usuarios = set()
    for doc in docs:
        for _k in _CAMPOS_USUARIO_TRAZABILIDAD:
            _u = (doc.get(_k) or "").strip()
            if _u:
                todos_usuarios.add(_u)
        for _h in (doc.get("historial_cambios") or []):
            if isinstance(_h, dict):
                _u = (_h.get("usuario") or "").strip()
                if _u:
                    todos_usuarios.add(_u)

    nombres_map = {}
    if todos_usuarios:
        for _udoc in coleccion_baseusuarios.find(
            {"usuario": {"$in": [u.upper() for u in todos_usuarios]}},
            {"usuario": 1, "nombre": 1, "_id": 0},
        ):
            _usr = str(_udoc.get("usuario", "")).upper()
            if _usr:
                nombres_map[_usr] = (_udoc.get("nombre") or "").strip()

    def _nombre_usuario(u):
        if not u:
            return None
        us = str(u).strip()
        return nombres_map.get(us.upper()) or us or None

    for doc in docs:
        for _k in _CAMPOS_USUARIO_TRAZABILIDAD:
            doc[f"{_k}_nombre"] = _nombre_usuario(doc.get(_k))
        for _h in (doc.get("historial_cambios") or []):
            if isinstance(_h, dict):
                _h["usuario_nombre"] = _nombre_usuario(_h.get("usuario"))


@router.get("/historico")
async def obtener_historico(
    fecha_inicio: str = "",
    fecha_fin: str = "",
    perfil: str = "",
    centro_distribucion: str = "",
    regional: str = ""
):
    """
    Obtiene planillas del historico (pedidos_medical_historico).
    Por defecto muestra las de hoy. Filtra por rango de fechas si se proporcionan.
    """
    try:
        # Filtro de fechas (día Colombia). El servidor corre en UTC, así que "hoy" y los
        # límites se calculan en zona America/Bogota (UTC-5).
        hoy = (datetime.now(timezone.utc) - _OFFSET_COLOMBIA).strftime("%Y-%m-%d")
        f_inicio = fecha_inicio if fecha_inicio else hoy
        f_fin = fecha_fin if fecha_fin else hoy

        # Ventana del día Colombia expresada como instantes UTC (Mongo guarda
        # fecha_movimiento_historico en UTC). Las +5 h alinean 00:00 Colombia con 05:00 UTC.
        fecha_inicio_dt = datetime.strptime(f_inicio, "%Y-%m-%d") + _OFFSET_COLOMBIA
        fecha_fin_dt = datetime.strptime(f_fin, "%Y-%m-%d") + timedelta(days=1) + _OFFSET_COLOMBIA

        filtro = {
            "fecha_movimiento_historico": {
                "$gte": fecha_inicio_dt,
                "$lt": fecha_fin_dt
            }
        }

        # Filtrar por regional para operativos
        perfiles_globales = ['ADMIN', 'ANALISTA', 'COORDINADOR', 'CONTROL', 'VISUALIZADOR']
        if perfil and perfil not in perfiles_globales and centro_distribucion:
            _aplicar_filtro_regional_operativo(filtro, centro_distribucion)

        # Filtro de regional elegido manualmente en el dropdown (perfiles globales).
        if regional:
            _aplicar_filtro_regional_dropdown(filtro, regional)

        logger.info(f"[HISTORICO] Filtro: {filtro}")

        docs = list(coleccion_historico.find(filtro).sort("fecha_movimiento_historico", -1))

        # Nombres legibles de los actores para la trazabilidad del modal del frontend.
        _resolver_nombres_trazabilidad(docs)

        for doc in docs:
            doc["_id"] = str(doc["_id"])

        logger.info(f"[HISTORICO] Documentos encontrados: {len(docs)}")

        return {
            "planillas": docs,
            "total": len(docs),
            "fecha_inicio": f_inicio,
            "fecha_fin": f_fin
        }

    except Exception as e:
        logger.error(f"Error al obtener historico: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Error al obtener historico: {str(e)}")


@router.get("/anulados")
async def obtener_anulados(
    fecha_inicio: str = "",
    fecha_fin: str = "",
    perfil: str = "",
    centro_distribucion: str = "",
    regional: str = ""
):
    """
    Obtiene planillas anuladas (pedidos_anulados).
    Si no se indican fechas, devuelve TODAS ordenadas por fecha_anulacion desc
    (los anulados se acumulan en el tiempo). Si se indican, filtra por rango en
    zona Colombia (UTC-5), igual que /historico pero sobre fecha_anulacion.
    """
    try:
        filtro = {}

        # Filtro opcional por rango de fechas (día Colombia) sobre fecha_anulacion.
        if fecha_inicio or fecha_fin:
            f_inicio = fecha_inicio if fecha_inicio else "1970-01-01"
            # Si solo viene fecha_inicio, tomar hasta 'hoy Colombia'.
            if fecha_fin:
                f_fin = fecha_fin
            else:
                f_fin = (datetime.now(timezone.utc) - _OFFSET_COLOMBIA).strftime("%Y-%m-%d")
            fecha_inicio_dt = datetime.strptime(f_inicio, "%Y-%m-%d") + _OFFSET_COLOMBIA
            fecha_fin_dt = datetime.strptime(f_fin, "%Y-%m-%d") + timedelta(days=1) + _OFFSET_COLOMBIA
            filtro["fecha_anulacion"] = {"$gte": fecha_inicio_dt, "$lt": fecha_fin_dt}

        # Filtrar por regional para operativos
        perfiles_globales = ['ADMIN', 'ANALISTA', 'COORDINADOR', 'CONTROL']
        if perfil and perfil not in perfiles_globales and centro_distribucion:
            _aplicar_filtro_regional_operativo(filtro, centro_distribucion)

        # Filtro de regional elegido manualmente en el dropdown (perfiles globales).
        if regional:
            _aplicar_filtro_regional_dropdown(filtro, regional)

        logger.info(f"[ANULADOS] Filtro: {filtro}")

        docs = list(coleccion_anulados.find(filtro).sort("fecha_anulacion", -1))

        for doc in docs:
            doc["_id"] = str(doc["_id"])

        logger.info(f"[ANULADOS] Documentos encontrados: {len(docs)}")

        return {
            "planillas": docs,
            "total": len(docs),
            "fecha_inicio": fecha_inicio or None,
            "fecha_fin": fecha_fin or None
        }

    except Exception as e:
        logger.error(f"Error al obtener anulados: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Error al obtener anulados: {str(e)}")


class ExportarHistoricoExcelRequest(BaseModel):
    """Modelo para exportar historico a Excel con filtros"""
    fecha_inicio: str
    fecha_fin: str
    perfil: str
    centro_distribucion: Optional[str] = None
    regional: Optional[str] = None
    busqueda: Optional[str] = None


@router.post("/historico/exportar-excel")
async def exportar_historico_excel(request: ExportarHistoricoExcelRequest):
    """
    Exporta planillas del historico a Excel con los datos directos de MongoDB.
    Aplica los mismos filtros de fecha, perfil y regional que la vista.
    """
    try:
        from fastapi.responses import Response
        from openpyxl import Workbook
        from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
        import io

        # % de uso del vehículo solicitado (mismos topes que la web).
        from rutas.indicadores_costo_operacion import TOPES_TIPO_VEH, _tipo_solicitado

        def _uso_vehiculo_pct(doc):
            """Uso del vehículo como DECIMAL (peso_real ÷ tope, ej. 0.794);
            None si el tipo no tiene tope conocido. Se pinta con formato
            porcentaje (0,0%) en la hoja."""
            tope = TOPES_TIPO_VEH.get(
                _tipo_solicitado(doc.get("tipo_veh_sicetac") or doc.get("tipo_vehiculo"))
            )
            if not tope:
                return None
            try:
                return round(float(doc.get("peso_real") or 0) / tope, 3)
            except (TypeError, ValueError):
                return None

        logger.info(f"=== EXPORTAR HISTORICO EXCEL ===")
        logger.info(f"Filtros: {request.fecha_inicio} a {request.fecha_fin}, perfil={request.perfil}, centro={request.centro_distribucion}")

        # Construir filtro de fechas (día Colombia, igual que GET /historico)
        hoy = (datetime.now(timezone.utc) - _OFFSET_COLOMBIA).strftime("%Y-%m-%d")
        f_inicio = request.fecha_inicio if request.fecha_inicio else hoy
        f_fin = request.fecha_fin if request.fecha_fin else hoy

        fecha_inicio_dt = datetime.strptime(f_inicio, "%Y-%m-%d") + _OFFSET_COLOMBIA
        fecha_fin_dt = datetime.strptime(f_fin, "%Y-%m-%d") + timedelta(days=1) + _OFFSET_COLOMBIA

        filtro = {
            "fecha_movimiento_historico": {
                "$gte": fecha_inicio_dt,
                "$lt": fecha_fin_dt
            }
        }

        # Filtrar por regional para operativos
        perfiles_globales = ['ADMIN', 'ANALISTA', 'COORDINADOR', 'CONTROL', 'VISUALIZADOR']
        if request.perfil and request.perfil not in perfiles_globales and request.centro_distribucion:
            _aplicar_filtro_regional_operativo(filtro, request.centro_distribucion)

        # Filtro de regional elegido manualmente en el dropdown (perfiles globales).
        if request.regional:
            _aplicar_filtro_regional_dropdown(filtro, request.regional)

        planillas_db = list(coleccion_historico.find(filtro).sort("fecha_movimiento_historico", -1))
        logger.info(f"Planillas historico encontradas con filtros: {len(planillas_db)}")

        # Filtro de búsqueda textual si viene
        if request.busqueda and request.busqueda.strip():
            termino = request.busqueda.strip().lower()
            planillas_db = [
                doc for doc in planillas_db
                if termino in (doc.get("consecutivo") or "").lower()
                or termino in (doc.get("planilla") or "").lower()
                or termino in (doc.get("pedido_vulcano") or "").lower()
                or termino in (doc.get("ruta") or "").lower()
                or termino in (doc.get("municipio_destino") or "").lower()
                or termino in (doc.get("regional") or "").lower()
            ]
            logger.info(f"Después de filtro búsqueda '{request.busqueda}': {len(planillas_db)} registros")

        if not planillas_db:
            raise HTTPException(status_code=404, detail="No se encontraron planillas en historico con los filtros indicados")

        # --- Generar Excel limpio con datos directos de MongoDB ---
        wb = Workbook()
        ws = wb.active
        ws.title = "Historico Pedidos"

        columnas = [
            "Consecutivo", "Planilla", "Pedido Vulcano", "Fecha Preaprobado", "Fecha Creación", "Estado",
            "Total Solicitado", "Diferencia", "Vl. Planeado MC", "Regional", "Placa", "Piezas",
            "Peso Real", "Peso SICETAC", "Cant. Pedidos", "Ruta", "Tipo Vehículo",
            "Vehículo SICETAC", "% Uso", "Flete Teórico", "Flete Solicitado",
            "Descargue", "Punto Adic.", "Desvío", "Aforo",
            "Municipio Principal", "Cliente Origen", "Cant. Destinos",
            "Código Pedido", "Observaciones",
            "Operativo", "Analista(s)", "Aprobador", "Asignó Pedido Vulcano"
        ]

        # Estilos
        header_font = Font(bold=True, color="FFFFFF", size=11)
        header_fill = PatternFill(start_color="004d40", end_color="004d40", fill_type="solid")
        header_alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
        data_alignment = Alignment(horizontal="left", vertical="center")
        number_alignment = Alignment(horizontal="right", vertical="center")
        thin_border = Border(
            left=Side(style='thin'), right=Side(style='thin'),
            top=Side(style='thin'), bottom=Side(style='thin')
        )

        # Anchos por columna
        anchos = {
            "Consecutivo": 22, "Planilla": 14, "Pedido Vulcano": 16, "Fecha Preaprobado": 20,
            "Fecha Creación": 20,
            "Estado": 18, "Total Solicitado": 16, "Diferencia": 16, "Vl. Planeado MC": 16, "Regional": 16,
            "Placa": 12, "Piezas": 10, "Peso Real": 12, "Peso SICETAC": 14,
            "Cant. Pedidos": 12, "Ruta": 18, "Tipo Vehículo": 14,
            "Vehículo SICETAC": 16, "% Uso": 10, "Flete Teórico": 16, "Flete Solicitado": 16,
            "Descargue": 14, "Punto Adic.": 14, "Desvío": 14, "Aforo": 14,
            "Municipio Principal": 20, "Cliente Origen": 22,
            "Cant. Destinos": 13, "Código Pedido": 20, "Observaciones": 25,
            "Operativo": 26, "Analista(s)": 30, "Aprobador": 26, "Asignó Pedido Vulcano": 28
        }

        # Cabeceras
        for col_idx, columna in enumerate(columnas, 1):
            cell = ws.cell(row=1, column=col_idx, value=columna)
            cell.font = header_font
            cell.fill = header_fill
            cell.alignment = header_alignment
            cell.border = thin_border
            ws.column_dimensions[chr(64 + col_idx) if col_idx <= 26 else chr(64 + (col_idx - 1) // 26) + chr(65 + (col_idx - 1) % 26)].width = anchos.get(columna, 16)

        # Colores para estados
        estado_fills = {
            "APROBADO": PatternFill(start_color="dcfce7", end_color="dcfce7", fill_type="solid"),
            "REQUIERE_APROBACION_COORDINADOR": PatternFill(start_color="fef3c7", end_color="fef3c7", fill_type="solid"),
            "REQUIERE_APROBACION_CONTROL": PatternFill(start_color="fee2e2", end_color="fee2e2", fill_type="solid"),
            "PREAPROBADO": PatternFill(start_color="e0f2fe", end_color="e0f2fe", fill_type="solid"),
        }
        estado_fonts = {
            "APROBADO": Font(bold=True, color="15803d", size=9),
            "REQUIERE_APROBACION_COORDINADOR": Font(bold=True, color="b45309", size=9),
            "REQUIERE_APROBACION_CONTROL": Font(bold=True, color="dc2626", size=9),
            "PREAPROBADO": Font(bold=True, color="0369a1", size=9),
        }
        money_font = Font(bold=True, color="005f56", size=10)
        diff_pos_font = Font(bold=True, color="b91c1c", size=10)
        diff_neg_font = Font(bold=True, color="15803d", size=10)
        even_fill = PatternFill(start_color="f8fffe", end_color="f8fffe", fill_type="solid")

        def fmt_recargo(val, fallback=0):
            if isinstance(val, (int, float)) and val != 0:
                return val
            if val is True or val == "SI":
                return fallback
            return 0

        def fmt_fecha(val):
            if not val:
                return ""
            if hasattr(val, "strftime"):
                return val.strftime("%Y-%m-%d %H:%M")
            return str(val)

        def num(val, default=0):
            try:
                if val is None or val == "":
                    return default
                return float(val)
            except (TypeError, ValueError):
                return default

        # ── Usuarios por rol ─────────────────────────────────────────────
        # Para cada planilla se arma una columna por rol participante:
        #   - Operativo             → quien registró la planilla (usuario_registro).
        #   - Analista(s)           → quienes editaron/tramitaron (historial_cambios)
        #                             con perfil ANALISTA en baseusuarios.
        #   - Aprobador             → quien aprobó (aprobado_por).
        #   - Asignó Pedido Vulcano → quien asignó el pedido (usuario_pedido_vulcano).
        # Los usernames se resuelven a nombre legible desde baseusuarios en una sola
        # consulta $in (cache por export); si no aparecen, se deja el username tal cual.
        _todos_usuarios = set()
        for _doc in planillas_db:
            for _k in ("usuario_registro", "usuario_modificacion", "aprobado_por",
                       "usuario_pedido_vulcano", "usuario_solicitud_autorizacion"):
                _u = (_doc.get(_k) or "").strip()
                if _u:
                    _todos_usuarios.add(_u)
            for _h in (_doc.get("historial_cambios") or []):
                if isinstance(_h, dict):
                    _u = (_h.get("usuario") or "").strip()
                    if _u:
                        _todos_usuarios.add(_u)
        _lookup_upper = [u.upper() for u in _todos_usuarios]
        info_map = {}  # {USUARIO_UPPER: {"nombre": str, "perfil": str}}
        if _lookup_upper:
            for _udoc in coleccion_baseusuarios.find(
                {"usuario": {"$in": _lookup_upper}},
                {"usuario": 1, "nombre": 1, "perfil": 1, "_id": 0},
            ):
                _usr = str(_udoc.get("usuario", "")).upper()
                if _usr:
                    info_map[_usr] = {
                        "nombre": (_udoc.get("nombre") or "").strip(),
                        "perfil": (_udoc.get("perfil") or "").strip(),
                    }

        def _roles_usuarios(doc, imap):
            """Devuelve dict {rol: nombre(s)} de quienes participaron en la planilla."""
            def _nombre(u):
                if not u:
                    return ""
                us = str(u).strip()
                if not us:
                    return ""
                info = imap.get(us.upper()) or {}
                return info.get("nombre") or us

            # Analistas: usuarios del historial_cambios con perfil ANALISTA, sin duplicar.
            analistas = []
            vistos = set()
            for _h in (doc.get("historial_cambios") or []):
                if not isinstance(_h, dict):
                    continue
                _u = (_h.get("usuario") or "").strip()
                if not _u or _u.lower() in vistos:
                    continue
                _info = imap.get(_u.upper()) or {}
                if (_info.get("perfil") or "").upper() == "ANALISTA":
                    vistos.add(_u.lower())
                    analistas.append(_info.get("nombre") or _u)

            return {
                "Operativo": _nombre(doc.get("usuario_registro")),
                "Analista(s)": "; ".join(analistas),
                "Aprobador": _nombre(doc.get("aprobado_por")),
                "Asignó Pedido Vulcano": _nombre(doc.get("usuario_pedido_vulcano")),
            }

        # Datos
        row_num = 2
        for i, doc in enumerate(planillas_db):
            try:
                estado = doc.get("estado", "PREAPROBADO")
                total_solicitado = num(doc.get("total_solicitado"))
                flete_teorico = num(doc.get("tarifa_calculada"))
                diferencia = num(doc.get("diferencia"), total_solicitado - flete_teorico)
                roles = _roles_usuarios(doc, info_map)

                valores = [
                    doc.get("consecutivo", ""),
                    doc.get("planilla", ""),
                    doc.get("pedido_vulcano", ""),
                    fmt_fecha(doc.get("fecha_preaprobado") or doc.get("fecha_creacion")),
                    fmt_fecha(doc.get("fecha_creacion")),
                    estado,
                    total_solicitado,
                    diferencia,
                    # (2026-12-09) Valor planeado Medical (solo FMC; históricos
                    # previos al cambio quedan con la celda vacía).
                    doc.get("valor_planeado_medical"),
                    doc.get("regional", ""),
                    doc.get("placa", ""),
                    doc.get("piezas", 0),
                    doc.get("peso_real", 0),
                    doc.get("peso_sicetac", doc.get("peso_real", 0)),
                    doc.get("cantidad_pedidos", ""),
                    doc.get("ruta", ""),
                    doc.get("tipo_vehiculo", ""),
                    doc.get("tipo_veh_sicetac") or doc.get("tipo_vehiculo", ""),
                    _uso_vehiculo_pct(doc),
                    flete_teorico,
                    doc.get("tarifa_base") or doc.get("tarifa_calculada", 0),
                    fmt_recargo(doc.get("requiere_descargue"), 50000),
                    fmt_recargo(doc.get("punto_adicional"), 80000),
                    fmt_recargo(doc.get("desvio"), 100000),
                    fmt_recargo(doc.get("aforo"), 0),
                    doc.get("municipio_destino", ""),
                    doc.get("cliente_origen", ""),
                    doc.get("cantidad_destinos", ""),
                    doc.get("codigo_pedido", ""),
                    doc.get("causal", ""),
                    roles["Operativo"],
                    roles["Analista(s)"],
                    roles["Aprobador"],
                    roles["Asignó Pedido Vulcano"],
                ]

                row_fill = even_fill if i % 2 == 0 else None

                for col_idx, valor in enumerate(valores, 1):
                    cell = ws.cell(row=row_num, column=col_idx, value=valor)
                    cell.border = thin_border

                    if row_fill:
                        cell.fill = row_fill

                    col_name = columnas[col_idx - 1]

                    # Columna Estado - badge
                    if col_name == "Estado":
                        cell.fill = estado_fills.get(estado, estado_fills["PREAPROBADO"])
                        cell.font = estado_fonts.get(estado, estado_fonts["PREAPROBADO"])
                        cell.alignment = Alignment(horizontal="center", vertical="center")
                        estado_label = {
                            "REQUIERE_APROBACION_COORDINADOR": "COORDINADOR",
                            "REQUIERE_APROBACION_CONTROL": "CONTROL",
                        }.get(estado, estado)
                        cell.value = estado_label

                    # Columna % Uso: decimal con formato porcentaje y semáforo
                    # de la web (rojo < 0,8; verde ≥ 0,8).
                    elif col_name == "% Uso":
                        cell.alignment = number_alignment
                        cell.number_format = '0.0%'
                        if valor is not None:
                            cell.font = Font(bold=True, color="E34948" if valor < 0.8 else "1BAF7A", size=10)

                    # Columnas monetarias
                    elif col_name in ("Flete Teórico", "Flete Solicitado", "Descargue", "Punto Adic.", "Desvío", "Aforo", "Total Solicitado"):
                        cell.font = money_font if col_name == "Total Solicitado" else Font(size=10)
                        cell.number_format = '$#,##0'
                        cell.alignment = number_alignment

                    # Columna Diferencia
                    elif col_name == "Diferencia":
                        if diferencia > 0:
                            cell.font = diff_pos_font
                        elif diferencia < 0:
                            cell.font = diff_neg_font
                        else:
                            cell.font = Font(color="666666", size=10)
                        cell.number_format = '$#,##0;[Red]-$#,##0;$0'
                        cell.alignment = number_alignment

                    # (2026-12-09) Columna Vl. Planeado MC (solo cliente FMC;
                    # vacía en históricos previos al cambio).
                    elif col_name == "Vl. Planeado MC":
                        if valor is not None:
                            cell.font = Font(bold=True, color="005f56", size=10)
                            cell.number_format = '$#,##0'
                        cell.alignment = number_alignment

                    # Columnas numéricas
                    elif col_name in ("Piezas", "Peso Real", "Peso SICETAC", "Cant. Pedidos", "Cant. Destinos"):
                        cell.alignment = number_alignment
                        if col_name in ("Peso Real", "Peso SICETAC"):
                            cell.number_format = '#,##0'

                    # Columnas de usuarios por rol (pueden tener varios nombres)
                    elif col_name in ("Operativo", "Analista(s)", "Aprobador", "Asignó Pedido Vulcano"):
                        cell.alignment = Alignment(horizontal="left", vertical="center", wrap_text=True)

                    else:
                        cell.alignment = data_alignment

                row_num += 1

            except Exception as e:
                logger.error(f"Error procesando historico {doc.get('planilla', '?')}: {str(e)}")
                continue

        # Auto-filtro
        ws.auto_filter.ref = f"A1:{chr(64 + len(columnas)) if len(columnas) <= 26 else chr(64 + (len(columnas) - 1) // 26) + chr(65 + (len(columnas) - 1) % 26)}{row_num - 1}"

        # Congelar primera fila
        ws.freeze_panes = "A2"

        # ── Hoja 2: "Detalle por Pedido" ─────────────────────────────────────
        # UNA FILA POR PEDIDO VULCANO (el negocio, no la guía de Siscore):
        # cada carro/planilla original tiene su propio `pedido_vulcano` y el
        # documento raíz de una fusión queda amarrado a un CONSECUTIVO FINAL.
        # Columnas: Consecutivo Final (raíz), Consecutivo Original (carro),
        # Planilla, Pedido Vulcano, Cliente, Piezas, Peso y el Costo Asignado
        # (cuánto terminó costando ese pedido Vulcano).
        # El costo se reparte proporcionalmente por piezas (cajas): el
        # total_solicitado del doc fusionado entre sus originales
        # (_repartir_flete por piezas, igual que _expandir_doc_a_filas) y, si
        # un mismo carro tuviera varios pedidos Vulcano, equitativamente entre
        # ellos → la suma de todas las filas es EXACTAMENTE el total_solicitado
        # de cada planilla. En no fusionadas, ambos consecutivos coinciden.
        from openpyxl.utils import get_column_letter

        ws2 = wb.create_sheet("Detalle por Pedido")
        columnas_detalle = [
            "Consecutivo Final", "Consecutivo Original", "Fecha Creación", "Planilla",
            "Pedido Vulcano", "Cliente", "Piezas", "Peso (kg)", "Costo Asignado",
        ]
        anchos_detalle = {
            "Consecutivo Final": 22, "Consecutivo Original": 22, "Fecha Creación": 17,
            "Planilla": 14, "Pedido Vulcano": 18, "Cliente": 30, "Piezas": 9,
            "Peso (kg)": 11, "Costo Asignado": 15,
        }
        for col_idx, columna in enumerate(columnas_detalle, 1):
            cell = ws2.cell(row=1, column=col_idx, value=columna)
            cell.font = header_font
            cell.fill = header_fill
            cell.alignment = header_alignment
            cell.border = thin_border
            ws2.column_dimensions[get_column_letter(col_idx)].width = anchos_detalle.get(columna, 16)

        def _derivar_carros(doc):
            """Carros (planillas originales) de un doc del histórico, con el
            total_solicitado del vehículo repartido por piezas entre ellos
            (misma política que _expandir_doc_a_filas): fusión → uno por
            original en fusion_info.datos_originales; no fusionada → el propio
            doc. Lleva también registros_detalle y codigo_pedido de cada carro
            para la hoja "Detalle por Guía"."""
            cons_final = doc.get("consecutivo", "")
            fusion_info = doc.get("fusion_info") or {}
            datos_originales = fusion_info.get("datos_originales") or []
            if fusion_info.get("es_fusionada") is True and datos_originales:
                # Fusión: repartir el total entre los carros por piezas.
                piezas_carros = []
                for d in datos_originales:
                    try:
                        piezas_carros.append(int(round(float(d.get("piezas", 0) or 0))))
                    except (TypeError, ValueError):
                        piezas_carros.append(0)
                reparto_carros = _repartir_flete(doc.get("total_solicitado"), piezas_carros)
                return [
                    {
                        "cons_orig": _consecutivo_original(d, idx, cons_final),
                        "fecha": d.get("fecha_creacion") or doc.get("fecha_creacion"),
                        "planilla": d.get("planilla") or doc.get("planilla", ""),
                        "pedido_vulcano": str(d.get("pedido_vulcano") or "").strip(),
                        "cliente": d.get("cliente_origen", ""),
                        "piezas": d.get("piezas", 0),
                        "peso": d.get("peso_real", 0),
                        "flete": reparto_carros[idx] if idx < len(reparto_carros) else 0,
                        "registros": d.get("registros_detalle") or [],
                        "codigo_pedido": d.get("codigo_pedido", ""),
                    }
                    for idx, d in enumerate(datos_originales)
                ]
            # Planilla normal: una sola entrada con su propio pedido Vulcano.
            return [{
                "cons_orig": cons_final,
                "fecha": doc.get("fecha_creacion"),
                "planilla": doc.get("planilla", ""),
                "pedido_vulcano": str(doc.get("pedido_vulcano") or "").strip(),
                "cliente": doc.get("cliente_origen", ""),
                "piezas": doc.get("piezas", 0),
                "peso": doc.get("peso_real", 0),
                "flete": doc.get("total_solicitado", 0),
                "registros": doc.get("registros_detalle") or [],
                "codigo_pedido": doc.get("codigo_pedido", ""),
            }]

        fila_detalle = 2
        tot_piezas = 0
        tot_peso = 0.0
        tot_costo = 0
        for i, doc in enumerate(planillas_db):
            try:
                row_fill_det = even_fill if i % 2 == 0 else None
                cons_final = doc.get("consecutivo", "")

                for carro in _derivar_carros(doc):
                    # Un carro normalmente tiene UN pedido Vulcano; si trae varios
                    # (concatenados en docs viejos) se abre una fila por pedido con
                    # el flete repartido equitativamente (piezas/peso sólo en la
                    # primera para no duplicar los totales).
                    pedidos_pv = [
                        c.strip() for c in carro["pedido_vulcano"].replace(";", ",").split(",")
                        if c.strip()
                    ] or ["-"]
                    reparto_pv = _repartir_flete(carro["flete"], [0] * len(pedidos_pv))

                    for j, pv in enumerate(pedidos_pv):
                        piezas_fila = int(round(num(carro["piezas"]))) if j == 0 else 0
                        peso_fila = num(carro["peso"]) if j == 0 else 0
                        valores_det = [
                            cons_final,
                            carro["cons_orig"],
                            fmt_fecha(carro["fecha"]),
                            carro["planilla"],
                            pv,
                            carro["cliente"],
                            piezas_fila,
                            peso_fila,
                            reparto_pv[j] if j < len(reparto_pv) else 0,
                        ]
                        for col_idx, valor in enumerate(valores_det, 1):
                            cell = ws2.cell(row=fila_detalle, column=col_idx, value=valor)
                            cell.border = thin_border
                            if row_fill_det:
                                cell.fill = row_fill_det
                            col_name = columnas_detalle[col_idx - 1]
                            if col_name == "Costo Asignado":
                                cell.number_format = '$#,##0'
                                cell.alignment = number_alignment
                                cell.font = money_font
                            elif col_name in ("Piezas", "Peso (kg)"):
                                cell.alignment = number_alignment
                                if col_name == "Peso (kg)":
                                    cell.number_format = '#,##0.0'
                            else:
                                cell.alignment = data_alignment
                        tot_piezas += piezas_fila
                        tot_peso += peso_fila
                        tot_costo += int(round(num(reparto_pv[j] if j < len(reparto_pv) else 0)))
                        fila_detalle += 1
            except Exception as e:
                logger.error(f"Error procesando detalle de {doc.get('planilla', '?')}: {str(e)}")
                continue

        # Fila de totales
        tot_font = Font(bold=True, color="FFFFFF", size=10)
        tot_fill = PatternFill(start_color="004d40", end_color="004d40", fill_type="solid")
        if fila_detalle > 2:
            ws2.cell(row=fila_detalle, column=1, value="TOTALES")
            ws2.cell(row=fila_detalle, column=7, value=tot_piezas)
            ws2.cell(row=fila_detalle, column=8, value=round(tot_peso, 1))
            ws2.cell(row=fila_detalle, column=9, value=tot_costo)
            for col_idx in range(1, len(columnas_detalle) + 1):
                cell = ws2.cell(row=fila_detalle, column=col_idx)
                cell.font = tot_font
                cell.fill = tot_fill
                cell.border = thin_border
                if col_idx in (7, 8, 9):
                    cell.alignment = number_alignment
                    if col_idx == 9:
                        cell.number_format = '$#,##0'
                    elif col_idx == 8:
                        cell.number_format = '#,##0.0'

        ws2.auto_filter.ref = f"A1:{get_column_letter(len(columnas_detalle))}{max(fila_detalle - 1, 2)}"
        ws2.freeze_panes = "A2"
        logger.info(f"Hoja 'Detalle por Pedido' generada: {fila_detalle - 2} filas")

        # ── Hoja 3: "Detalle por Guía" ───────────────────────────────────────
        # UNA FILA POR GUÍA de Siscore (un nivel más profundo que la hoja 2):
        # el flete que la hoja 2 asigna a cada carro se reparte ahora entre
        # las guías de ese carro proporcionalmente a sus piezas (mismo
        # _repartir_flete) → la suma de las filas de un carro es EXACTAMENTE
        # el costo asignado al carro, y la del total el total_solicitado.
        # Guías desde registros_detalle (una entrada por guía del Excel del
        # portal, desde 2026-06-19); docs viejos sin detalle → guías del
        # campo codigo_pedido con reparto equitativo; carro sin guías → una
        # fila "-" que conserva su costo para que los totales cuadren.
        ws3 = wb.create_sheet("Detalle por Guía")
        columnas_guia = [
            "Consecutivo Final", "Consecutivo Original", "Planilla", "Pedido Vulcano",
            "Guía", "Cliente", "Destinatario", "Municipio Destino",
            "Piezas", "Peso (kg)", "Costo Asignado",
        ]
        anchos_guia = {
            "Consecutivo Final": 22, "Consecutivo Original": 22, "Planilla": 14,
            "Pedido Vulcano": 18, "Guía": 16, "Cliente": 30, "Destinatario": 28,
            "Municipio Destino": 20, "Piezas": 9, "Peso (kg)": 11, "Costo Asignado": 15,
        }
        for col_idx, columna in enumerate(columnas_guia, 1):
            cell = ws3.cell(row=1, column=col_idx, value=columna)
            cell.font = header_font
            cell.fill = header_fill
            cell.alignment = header_alignment
            cell.border = thin_border
            ws3.column_dimensions[get_column_letter(col_idx)].width = anchos_guia.get(columna, 16)

        def _guias_de_carro(carro):
            """Guías de un carro: registros_detalle si existe (datos propios por
            guía); si no, las del campo codigo_pedido (guías concatenadas); si
            tampoco, una fila '-' que conserva el costo del carro."""
            registros = carro.get("registros") or []
            guias = []
            for r in registros:
                if not isinstance(r, dict):
                    continue
                guia = str(r.get("Guia") or r.get("Codigo Pedido") or "").strip()
                if not guia:
                    continue
                guias.append({
                    "guia": guia,
                    "cliente": r.get("Cliente Origen") or carro["cliente"] or "",
                    "nombre": r.get("Nombre", ""),
                    "destino": r.get("Municipio Destino", ""),
                    "piezas": r.get("Piezas", 0),
                    "peso": r.get("Peso Real", 0),
                })
            if not guias:
                for g in str(carro.get("codigo_pedido") or "").replace(";", ",").split(","):
                    g = g.strip()
                    if g:
                        guias.append({
                            "guia": g, "cliente": carro["cliente"] or "",
                            "nombre": "", "destino": "", "piezas": 0, "peso": 0,
                        })
            if not guias:
                guias = [{
                    "guia": "-", "cliente": carro["cliente"] or "",
                    "nombre": "", "destino": "", "piezas": 0, "peso": 0,
                }]
            return guias

        fila_guia = 2
        tot_piezas_g = 0
        tot_peso_g = 0.0
        tot_costo_g = 0
        for i, doc in enumerate(planillas_db):
            try:
                row_fill_g = even_fill if i % 2 == 0 else None
                cons_final = doc.get("consecutivo", "")

                for carro in _derivar_carros(doc):
                    guias = _guias_de_carro(carro)
                    reparto_guias = _repartir_flete(carro["flete"], [g["piezas"] for g in guias])

                    for j, g in enumerate(guias):
                        piezas_fila_g = int(round(num(g["piezas"])))
                        peso_fila_g = num(g["peso"])
                        costo_g = reparto_guias[j] if j < len(reparto_guias) else 0
                        valores_g = [
                            cons_final,
                            carro["cons_orig"],
                            carro["planilla"],
                            carro["pedido_vulcano"] or "-",
                            g["guia"],
                            g["cliente"],
                            g["nombre"],
                            g["destino"],
                            piezas_fila_g,
                            peso_fila_g,
                            costo_g,
                        ]
                        for col_idx, valor in enumerate(valores_g, 1):
                            cell = ws3.cell(row=fila_guia, column=col_idx, value=valor)
                            cell.border = thin_border
                            if row_fill_g:
                                cell.fill = row_fill_g
                            col_name = columnas_guia[col_idx - 1]
                            if col_name == "Costo Asignado":
                                cell.number_format = '$#,##0'
                                cell.alignment = number_alignment
                                cell.font = money_font
                            elif col_name in ("Piezas", "Peso (kg)"):
                                cell.alignment = number_alignment
                                if col_name == "Peso (kg)":
                                    cell.number_format = '#,##0.0'
                            else:
                                cell.alignment = data_alignment
                        tot_piezas_g += piezas_fila_g
                        tot_peso_g += peso_fila_g
                        tot_costo_g += int(round(num(costo_g)))
                        fila_guia += 1
            except Exception as e:
                logger.error(f"Error procesando detalle por guía de {doc.get('planilla', '?')}: {str(e)}")
                continue

        # Fila de totales
        if fila_guia > 2:
            ws3.cell(row=fila_guia, column=1, value="TOTALES")
            ws3.cell(row=fila_guia, column=9, value=tot_piezas_g)
            ws3.cell(row=fila_guia, column=10, value=round(tot_peso_g, 1))
            ws3.cell(row=fila_guia, column=11, value=tot_costo_g)
            for col_idx in range(1, len(columnas_guia) + 1):
                cell = ws3.cell(row=fila_guia, column=col_idx)
                cell.font = tot_font
                cell.fill = tot_fill
                cell.border = thin_border
                if col_idx in (9, 10, 11):
                    cell.alignment = number_alignment
                    if col_idx == 11:
                        cell.number_format = '$#,##0'
                    elif col_idx == 10:
                        cell.number_format = '#,##0.0'

        ws3.auto_filter.ref = f"A1:{get_column_letter(len(columnas_guia))}{max(fila_guia - 1, 2)}"
        ws3.freeze_panes = "A2"
        logger.info(f"Hoja 'Detalle por Guía' generada: {fila_guia - 2} filas")

        output = io.BytesIO()
        wb.save(output)
        output.seek(0)

        logger.info(f"Excel historico generado: {row_num - 3} filas")

        return Response(
            content=output.read(),
            media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            headers={
                "Content-Disposition": f"attachment; filename=historico_{f_inicio}_{f_fin}.xlsx"
            }
        )

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error al exportar historico Excel: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Error al exportar historico: {str(e)}")


@router.get("/obtener-resultados-recientes")
async def obtener_resultados_recientes(limite: int = 100, perfil: str = "", centro_distribucion: str = "", usuario: str = ""):
    """
    Obtiene todos los planillas de pedidos_medical (cada documento es una planilla).
    Para operativos, filtra por su regional. Perfiles globales ven todas.
    Las planillas en estado CREADO (borrador del operativo) solo las ve el ADMIN y el
    propio operativo creador; el resto de perfiles no las ve hasta que pasen a PREAPROBADO.
    """
    try:
        logger.info(f"[OBTENER RESULTADOS] Limite: {limite}, Perfil: {perfil}, Centro: {centro_distribucion}, Usuario: {usuario}")

        # Construir filtro base
        filtro = {"fusionada": {"$ne": True}}

        # Perfiles globales ven todas las regionales
        perfiles_globales = ['ADMIN', 'ANALISTA', 'COORDINADOR', 'CONTROL']

        if perfil and perfil not in perfiles_globales and centro_distribucion:
            _aplicar_filtro_regional_operativo(filtro, centro_distribucion)
            logger.info(f"[OBTENER RESULTADOS] Filtro por regional (OPERATIVO): {filtro}")

        # Visibilidad del estado CREADO (borrador): ocultarlo salvo para ADMIN y para el
        # operativo creador. Se compone con el posible $or del filtro regional envolviéndolo
        # en un $and para evitar colisión de la clave "$or".
        condiciones_and = []
        if perfil != "ADMIN":
            if perfil == "OPERATIVO" and usuario:
                condiciones_and.append({"$or": [
                    {"estado": {"$ne": "CREADO"}},
                    {"estado": "CREADO", "usuario_registro": usuario},
                ]})
            else:
                condiciones_and.append({"estado": {"$ne": "CREADO"}})
        if condiciones_and:
            if "$or" in filtro:
                existente = dict(filtro)
                filtro.clear()
                filtro["$and"] = [existente] + condiciones_and
            else:
                for cond in condiciones_and:
                    filtro.update(cond)
            logger.info(f"[OBTENER RESULTADOS] Filtro visibilidad CREADO aplicado: {filtro}")

        # Contar total de documentos
        total_docs = coleccion_pedidos_medical.count_documents(filtro)
        logger.info(f"[OBTENER RESULTADOS] Total documentos con filtro: {total_docs}")

        # Traer planillas filtradas. Se INCLUYE registros_detalle para que el frontend
        # pueda expandir cada planilla y mostrar el listado de pedidos (decisión 2026-07-06).
        planillas = list(coleccion_pedidos_medical.find(filtro).sort("fecha_creacion", -1).limit(limite))

        # Nombres legibles de los actores para la trazabilidad del modal del frontend.
        _resolver_nombres_trazabilidad(planillas)

        # Convertir ObjectId a string
        for planilla in planillas:
            planilla["_id"] = str(planilla["_id"])

        logger.info(f"[OBTENER RESULTADOS] Planillas encontradas: {len(planillas)}")

        return {
            "planillas": planillas,
            "total": len(planillas)
        }

    except Exception as e:
        logger.error(f"Error al obtener resultados recientes: {str(e)}")
        raise HTTPException(
            status_code=500,
            detail=f"Error al obtener resultados: {str(e)}"
        )

        busquedas = list(coleccion_pedidos_medical.find(
            {"usuario": usuario}
        ).sort("fecha_creacion", -1).limit(limite))

        logger.info(f"[OBTENER BUSQUEDAS] Busquedas encontradas para usuario {usuario}: {len(busquedas)}")

        # Convertir ObjectId a string
        for bus in busquedas:
            bus["_id"] = str(bus["_id"])

        return {
            "busquedas": busquedas,
            "total": len(busquedas)
        }

    except Exception as e:
        logger.error(f"Error al obtener búsquedas recientes: {str(e)}")
        raise HTTPException(
            status_code=500,
            detail=f"Error al obtener búsquedas: {str(e)}"
        )


# ============= ENDPOINTS PARA GESTIÓN DE CAUSALES =============

@router.get("/causales")
async def obtener_causales():
    """
    Obtiene todas las causales activas para fusión de planillas.
    """
    try:
        causales = list(coleccion_causales.find({"activo": True}))
        for c in causales:
            c["_id"] = str(c["_id"])
        return {"causales": causales}
    except Exception as e:
        logger.error(f"Error al obtener causales: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Error al obtener causales: {str(e)}")


@router.get("/causales/todas")
async def obtener_todas_causales():
    """
    Obtiene todas las causales (activas e inactivas) - solo para admin.
    """
    try:
        causales = list(coleccion_causales.find({}).sort("fecha_creacion", -1))
        for c in causales:
            c["_id"] = str(c["_id"])
        return {"causales": causales}
    except Exception as e:
        logger.error(f"Error al obtener todas las causales: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Error al obtener causales: {str(e)}")


@router.post("/causales")
async def crear_causal(request: CausalRequest):
    """
    Crea una nueva causal de fusión.
    """
    try:
        # Verificar si ya existe una causal con ese nombre
        existente = coleccion_causales.find_one({"nombre": {"$regex": f"^{request.nombre}$", "$options": "i"}})
        if existente:
            raise HTTPException(status_code=400, detail="Ya existe una causal con ese nombre")

        nueva_causal = {
            "nombre": request.nombre,
            "activo": request.activo,
            "fecha_creacion": datetime.now()
        }
        result = coleccion_causales.insert_one(nueva_causal)
        nueva_causal["_id"] = str(result.inserted_id)
        logger.info(f"Causal creada: {nueva_causal['_id']} - {request.nombre}")
        return {"mensaje": "Causal creada exitosamente", "causal": nueva_causal}
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error al crear causal: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Error al crear causal: {str(e)}")


@router.put("/causales/{causal_id}")
async def actualizar_causal(causal_id: str, request: CausalRequest):
    """
    Actualiza una causal existente.
    """
    try:
        from bson import ObjectId
        if not ObjectId.is_valid(causal_id):
            raise HTTPException(status_code=400, detail="ID de causal inválido")

        campos_actualizar = {
            "nombre": request.nombre,
            "activo": request.activo
        }
        resultado = coleccion_causales.update_one(
            {"_id": ObjectId(causal_id)},
            {"$set": campos_actualizar}
        )

        if resultado.matched_count == 0:
            raise HTTPException(status_code=404, detail="Causal no encontrada")

        logger.info(f"Causal actualizada: {causal_id}")
        return {"mensaje": "Causal actualizada exitosamente"}
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error al actualizar causal: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Error al actualizar causal: {str(e)}")


@router.delete("/causales/{causal_id}")
async def eliminar_causal(causal_id: str):
    """
    Elimina (desactiva) una causal.
    """
    try:
        from bson import ObjectId
        if not ObjectId.is_valid(causal_id):
            raise HTTPException(status_code=400, detail="ID de causal inválido")

        resultado = coleccion_causales.update_one(
            {"_id": ObjectId(causal_id)},
            {"$set": {"activo": False}}
        )

        if resultado.matched_count == 0:
            raise HTTPException(status_code=404, detail="Causal no encontrada")

        logger.info(f"Causal eliminada (desactivada): {causal_id}")
        return {"mensaje": "Causal eliminada exitosamente"}
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error al eliminar causal: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Error al eliminar causal: {str(e)}")


@router.post("/causales/inicializar")
async def inicializar_causales():
    """
    Inicializa las causales por defecto si no existen.
    """
    try:
        causales_por_defecto = [
            {"nombre": "lleva paqueteo", "activo": True},
            {"nombre": "no se consiguio vehiculo", "activo": True}
        ]

        creadas = []
        for causal_def in causales_por_defecto:
            existente = coleccion_causales.find_one({"nombre": {"$regex": f"^{causal_def['nombre']}$", "$options": "i"}})
            if not existente:
                nueva_causal = {
                    "nombre": causal_def["nombre"],
                    "activo": causal_def["activo"],
                    "fecha_creacion": datetime.now()
                }
                result = coleccion_causales.insert_one(nueva_causal)
                nueva_causal["_id"] = str(result.inserted_id)
                creadas.append(nueva_causal)
                logger.info(f"Causal inicializada: {nueva_causal['_id']} - {causal_def['nombre']}")

        if creadas:
            return {"mensaje": f"Se inicializaron {len(creadas)} causales", "causales": creadas}
        else:
            return {"mensaje": "Las causales por defecto ya existen", "causales": []}
    except Exception as e:
        logger.error(f"Error al inicializar causales: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Error al inicializar causales: {str(e)}")
