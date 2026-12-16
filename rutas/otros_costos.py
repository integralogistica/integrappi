"""
Módulo «Otros Costos» — Integrapp.

Gestiona los costos adicionales que algunos vehículos generan después de prestado
el servicio (parqueadero, peaje, cargue, horas adicionales, etc.). El equipo
operativo registra una solicitud asociada a uno o varios pedidos de Vulcano
(consultados en `pedidos_medical_historico`), y esta sigue un flujo de aprobación
por monto → pago → histórico, con trazabilidad completa.

Colecciones (base de datos `integra`):
  - `otros_costos`            ciclo activo (borrador, pendiente_aprobacion, devuelto, rechazado, aprobado)
  - `historico_otros_costos`  solicitudes pagadas
  - `anulados_otros_costos`   solicitudes anuladas

Seguridad: el perfil NO se confía del frontend. Cada endpoint recibe `usuario` y
lo resuelve contra `baseusuarios` para autorizar con el perfil real.
"""

import asyncio
import logging
import os
import re
from datetime import datetime, timedelta, timezone
from io import BytesIO
from typing import List, Literal, Optional
from uuid import uuid4

from bson import ObjectId
from fastapi import APIRouter, Depends, File, Form, HTTPException, Query, Request, UploadFile, status
from fastapi.responses import Response
from google.cloud import storage
from PIL import Image
from pydantic import BaseModel, Field, ValidationError, field_validator
from pymongo.errors import DuplicateKeyError

from bd.bd_cliente import bd_cliente
from Funciones.utilidades_texto import norm_cliente_oc
from Funciones.whatsapp_utils_integra import enviar_template_sync
from rutas.baseusuarios import obtener_baseusuario_actual

logger = logging.getLogger(__name__)
# ── Identidad desde JWT (2026-12-11, auditoría de seguridad) ───────────────────
# Antes TODA la autorización de este módulo se basaba en el parámetro
# `usuario` que enviaba el frontend (query o body): cualquiera que conociera
# un nombre de usuario ADMIN podía actuar en su nombre (los perfiles se
# derivaban de la BD, pero la IDENTIDAD era declarada por el cliente).
# Ahora el router EXIGE Bearer JWT del login de baseusuarios y la identidad
# se toma del TOKEN: el `usuario=` que siga enviando el frontend se IGNORA.
# Los endpoints no cambiaron: _resolver_usuario() devuelve el mismo dict de
# siempre, solo que ahora sale del token (ContextVar por request).
from contextvars import ContextVar  # noqa: E402

_actor_oc: ContextVar[Optional[dict]] = ContextVar("actor_otros_costos", default=None)


async def _actor_desde_token(actual: dict = Depends(obtener_baseusuario_actual)) -> dict:
    """Dependencia a nivel de ROUTER: valida el JWT, arma el dict de actor con
    la MISMA forma que producía _resolver_usuario (los endpoints no se tocan)."""
    actor = {
        "usuario": actual["usuario"],
        "perfil": str(actual.get("perfil", "")).upper(),
        "regional": actual.get("regional", ""),
        "nombre": actual.get("nombre", ""),
        "id": actual["id"],
        "clientes_aprobacion": [
            c for c in (actual.get("clientes_aprobacion") or []) if isinstance(c, str)
        ],
    }
    _actor_oc.set(actor)
    return actor


router = APIRouter(
    prefix="/otros-costos",
    tags=["Otros Costos"],
    dependencies=[Depends(_actor_desde_token)],
)

# Colombia = UTC-5. El servidor corre en UTC y Mongo guarda los datetime como
# instantes UTC; los límites por "día Colombia" se alinean sumando 5 h.
_OFFSET_COLOMBIA = timedelta(hours=5)
LIMITE_COORDINADOR = 500000  # Coordinador aprueba hasta este valor inclusive
LIMITE_VALOR_SOLICITUD = 5_000_000  # Valor total máximo permitido por solicitud

# ── Adjuntos (soportes) en Google Cloud Storage ───────────────────────────────
# Mismo patrón que rutas/vehiculos.py: bucket PRIVADO compartido, carpeta propia
# del módulo. En Mongo solo se guarda la RUTA del blob (OtrosCostos/...); los
# endpoints de lectura la convierten en URL firmada v4 temporal — nunca pública.
BUCKET_OC = os.getenv("OTROS_COSTOS_BUCKET", "integrapp-privado")
CARPETA_OC = "OtrosCostos"
OC_URL_FIRMADA_MIN = int(os.getenv("OTROS_COSTOS_URL_FIRMADA_MIN", "60"))
MAX_ADJUNTOS_OC = 10                      # tope TOTAL por solicitud (existentes + nuevos)
MAX_TAMANO_ADJUNTO_OC = 10 * 1024 * 1024  # 10 MB por archivo
TIPOS_ADJUNTO_OC = {"image/jpeg", "image/jpg", "image/png", "application/pdf"}

# ── Plantillas de notificación WhatsApp (Meta, es_CO) ─────────────────────────
# Una plantilla por evento del flujo. Requieren crearse/aprobarse en Meta Business
# Manager; mientras no existan, el envío falla en silencio (solo log) y la acción
# del flujo igual se completa. El destinatario y el número se resuelven en backend
# desde `baseusuarios` (no se confía en el frontend).
#   (nombre, idioma)
PLANTILLA_OC_APROBACION = ("oc_solicitud_aprobacion", "es_CO")  # → COORDINADOR/CONTROL
PLANTILLA_OC_TRAMITE = ("oc_para_tramite", "es_CO")            # → ANALISTA
PLANTILLA_OC_PAGO = ("oc_para_pago", "es_CO")                  # → FINANCIERO
PLANTILLA_OC_PAGADA = ("oc_pago_realizado", "es_CO")           # → OPERATIVO creador
PLANTILLA_OC_PAGA_COND = ("oc_pago_conductor", "es_CO")        # → CONDUCTOR (resumen del pago)
PLANTILLA_OC_DEVUELTA = ("oc_devuelta", "es_CO")               # → OPERATIVO creador
PLANTILLA_OC_RECH_ANUL = ("oc_rechazada_anulada", "es_CO")     # → OPERATIVO creador

# Catálogo por defecto de causales/tipos de costo (se siembra en `causales_otros_costos`).
# Editable directamente en Mongo: si la colección tiene documentos, se usa tal cual.
CAUSALES_OTROS_COSTOS_DEFAULT = [
    "AFORO", "CARGUE", "DESCARGUE", "DESVIO", "DEVOLUCIONES",
    "ENTREGA EN VEREDA", "OTROS", "PUNTO ADICIONAL", "RECOLECCIONES",
    "REQUERIMIENTO", "STAND BY", "TRASBORDO", "TRASLADO", "URGENCIA",
]
# Catálogo de bancos (nombre + código bancario). Se siembra en `bancos_otros_costos`
# con el mismo patrón que clientes/causales: editable directamente en Mongo.
# Nota: NEQUI/DAVIPLATA/BANCOLOMBIA A LA MANO son billeteras asociadas a un banco
# (comparten código con su banco matriz, según la lista oficial enviada).
BANCOS_OTROS_COSTOS_DEFAULT = [
    {"nombre": "BANCO DE LA REPUBLICA", "codigo": "0"},
    {"nombre": "BANCO DE BOGOTA", "codigo": "1"},
    {"nombre": "BANCO POPULAR", "codigo": "2"},
    {"nombre": "ITAU CORPBANCA COLOMBIA S.A.", "codigo": "6"},
    {"nombre": "BANCOLOMBIA", "codigo": "7"},
    {"nombre": "CITIBANK COLOMBIA", "codigo": "9"},
    {"nombre": "GNB SUDAMERIS S.A.", "codigo": "12"},
    {"nombre": "BBVA", "codigo": "13"},
    {"nombre": "COLPATRIA", "codigo": "19"},
    {"nombre": "OCCIDENTE", "codigo": "23"},
    {"nombre": "CAJA SOCIAL", "codigo": "32"},
    {"nombre": "BANCO AGRARIO DE COLOMBIA S.A.", "codigo": "40"},
    {"nombre": "DAVIVIENDA", "codigo": "51"},
    {"nombre": "AV VILLAS", "codigo": "52"},
    {"nombre": "BANCO W S.A.", "codigo": "53"},
    {"nombre": "BANCO CREDIFINANCIERA S.A.C.F", "codigo": "58"},
    {"nombre": "BANCAMIA", "codigo": "59"},
    {"nombre": "BANCO PICHINCHA S.A.", "codigo": "60"},
    {"nombre": "BANCOOMEVA", "codigo": "61"},
    {"nombre": "CMR FALABELLA S.A.", "codigo": "62"},
    {"nombre": "BANCO FINANDINA S.A.", "codigo": "63"},
    {"nombre": "BANCO SANTANDER DE NEGOCIOS COLOMBIA S.A.", "codigo": "65"},
    {"nombre": "BANCO COOPERATIVO COOPCENTRAL", "codigo": "66"},
    {"nombre": "BANCO COMPARTIR S.A", "codigo": "67"},
    {"nombre": "BANCO SERFINANZA S.A", "codigo": "69"},
    {"nombre": "NEQUI", "codigo": "507"},
    {"nombre": "DAVIPLATA", "codigo": "51"},
    {"nombre": "BANCOLOMBIA A LA MANO", "codigo": "7"},
    {"nombre": "LULO", "codigo": "70"},
]
TIPOS_CUENTA = ["Ahorros", "Corriente", "Depósito electrónico", "BILLETERA DIGITAL", "TARJETA PREPAGO"]
TIPOS_ID_TITULAR = ["CC", "NIT"]
# Catálogo por defecto de clientes para el formulario (se siembra en `clientes_otros_costos`).
# Editable directamente en Mongo: si la colección tiene documentos, se usa tal cual.
CLIENTES_OTROS_COSTOS_DEFAULT = [
    "FRESENIUS MEDICAL CARE",
    "CONGRUPO",
    "FRESENIUS KABI",
    "DAVITA",
    "FK SERVICIO TECNICO",
    "ORTOPEDICOS FUTURO COLOMBIA",
    "DISTRIBUIDORA COMTEK S.A.S.",
    "QUIMICA AVANZADA SAS",
    "MINISO COLOMBIA SAS",
    "HUNTER DOUGLAS DE COLOMBIA SAS",
    
]
# Catálogo por defecto de proveedores para el formulario (se siembra en
# `proveedores_otros_costos`). Mismo patrón que clientes/causales: editable
# directamente en Mongo (documentos `{ "nombre": ..., "nit": ... }`) sin tocar
# código. El NIT queda almacenado para uso futuro (p. ej. pagos/contabilidad);
# el dropdown del formulario sólo usa el `nombre`.
PROVEEDORES_OTROS_COSTOS_DEFAULT = [
    {"nombre": "OTROS"},
    {"nombre": "CONDUCTOR CONTRATA"},
    {"nombre": "AEROSUR SAS", "nit": "838000218"},
    {"nombre": "ALL CARGO TRANSPORTE DE CARGA SAS", "nit": "900109610"},
    {"nombre": "AUTO MONTACARGAS GILCAR SAS", "nit": "800214054"},
    {"nombre": "CARIBE CARGO SAS", "nit": "830029321"},
    {"nombre": "CGR TRANSPORTES SIN FRONTERAS SAS", "nit": "900304221"},
    {"nombre": "COLOMBIAN AIR CARGO SAS", "nit": "830069259"},
    {"nombre": "COLOMBIANA DE GELES SAS", "nit": "830514982"},
    {"nombre": "GRÚAS & EQUIPOS DEL NORTE SAS", "nit": "900681097"},
    {"nombre": "GRUPO GLM SAS", "nit": "900135005"},
    {"nombre": "INTERMODAL SAS", "nit": "860053047"},
    {"nombre": "LOGÍSTICA ROBLE SAS", "nit": "901515484"},
    {"nombre": "M.K. SOLUCIONES LOGÍSTICAS SAS", "nit": "900936943"},
    {"nombre": "MAXCONTROL SAS", "nit": "900416068"},
    {"nombre": "CARLOS VICENTE PÉREZ RAMÍREZ (PERSONA NATURAL)", "nit": "80047876"},
    {"nombre": "PM SOLUCIONES SAS", "nit": "901271414"},
    {"nombre": "RAFAEL ESPINOSA G Y CÍA. SAS", "nit": "800202447"},
    {"nombre": "SERUTIL SAS", "nit": "901286849"},
    {"nombre": "SOPORTE OPERATIVO SAS", "nit": "900592096"},
    {"nombre": "COOPERATIVA DE TRANSPORTADORES DE TAME — COOTRANSTAME", "nit": "892099421"},
    {"nombre": "UNIÓN TEMPORAL EMINSER-SOLOASEO 2023", "nit": "901076825"},
    {"nombre": "G4S SECURE SOLUTIONS COLOMBIA SA", "nit": "860013951"},
    {"nombre": "ORGANIZACIÓN TERPEL SA", "nit": "830095213"},
    {"nombre": "ZILOG PARQUE INDUSTRIAL P.H.", "nit": "901042470"},
    {"nombre": "OPERACIONES NACIONALES DE MERCADEO LTDA. (OPEN MARKET LTDA.)", "nit": "860350940"},
]
# Tipos de costo que EXIGEN proveedor (cargues y descargues: siempre debe ir una opción).
TIPOS_COSTO_REQUIEREN_PROVEEDOR = {"CARGUE", "DESCARGUE"}
ESTADOS_VALIDOS = [
    "borrador", "pendiente_aprobacion", "devuelto", "rechazado",
    "aprobado", "pagado", "anulado",
]

# ── Conexión MongoDB ──────────────────────────────────────────────────────────
client = bd_cliente
db = client["integra"]
col_activos = db["otros_costos"]
col_historico = db["historico_otros_costos"]
col_anulados = db["anulados_otros_costos"]
col_historico_pedidos = db["pedidos_medical_historico"]   # solo lectura (lookup)
col_usuarios = db["baseusuarios"]                          # resolución de identidad
col_clientes = db["clientes_otros_costos"]                 # catálogo de clientes (formulario)
col_causales = db["causales_otros_costos"]                 # catálogo de tipos de costo (formulario)
col_proveedores = db["proveedores_otros_costos"]           # catálogo de proveedores (formulario)
col_bancos = db["bancos_otros_costos"]                     # catálogo de bancos: nombre + código
col_aforadores = db["aforadores_otros_costos"]             # (2026-11-04) catálogo de aforadores (auto-alimentado por uso)

# Índices (idempotentes al importar, igual patrón que siscore_consultas.py).
# `consecutivo` unique en activos → anti-colisión en la generación del consecutivo.
try:
    col_activos.create_index([("consecutivo", 1)], unique=True, name="idx_oc_consecutivo")
except Exception as _e:
    logger.warning(f"[OTROS_COSTOS] No se pudo crear índice unique 'consecutivo' en activos: {_e}")
for _col, _nombre in (
    (col_historico, "idx_oc_hist_consecutivo"),
    (col_anulados, "idx_oc_anul_consecutivo"),
):
    try:
        _col.create_index([("consecutivo", 1)], name=_nombre)
    except Exception as _e:
        logger.warning(f"[OTROS_COSTOS] No se pudo crear índice 'consecutivo': {_e}")
for _col in (col_activos, col_historico, col_anulados):
    for _fld in ("estado", "usuario_registro", "pedidos_normalizados"):
        try:
            _col.create_index(_fld)
        except Exception:
            pass
    try:
        _col.create_index([("created_at", -1)], name=f"idx_oc_created_{_col.name}")
    except Exception:
        pass
# (2026-11-04) Catálogo de aforadores: unique por nombre (anti-duplicados).
try:
    col_aforadores.create_index([("nombre", 1)], unique=True, name="idx_oc_aforadores_nombre")
except Exception as _e:
    logger.warning(f"[OTROS_COSTOS] No se pudo crear índice unique 'nombre' en aforadores: {_e}")


# ── Utilidades de tiempo ──────────────────────────────────────────────────────
def _ahora_utc() -> datetime:
    """UTC actual como datetime naive (igualconvención que el resto del sistema)."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _hoy_colombia() -> datetime:
    """Fecha/hora actual en zona Colombia (UTC-5) como datetime naive."""
    return _ahora_utc() - _OFFSET_COLOMBIA


# ── Regional: normalización de formatos ───────────────────────────────────────
# La regional vive en 3 formatos según el campo:
#   - baseusuarios.regional y otros_costos.regional_registro   -> CÓDIGO CO (CO04...)
#   - otros_costos.datos_servicio.centro_distribucion         -> NOMBRE DE BODEGA
#   - también aparece el nombre de ciudad (CALI/BARRANQUILLA/...)
# Estos maps permiten traducir entre los tres para filtrar de forma robusta
# (incluye docs viejos cuyo regional_registro pudo no quedar poblado).
CO_A_REGIONAL = {
    "CO04": "BARRANQUILLA", "CO05": "CALI", "CO06": "BUCARAMANGA",
    "CO07": "FUNZA", "CO09": "MEDELLIN",
}
REGIONAL_A_BODEGA = {
    "BARRANQUILLA": "JUAN MINA", "CALI": "YUMBO", "MEDELLIN": "GIRARDOTA",
    # BUCARAMANGA y FUNZA no tienen bodega de origen distinta: identidad.
    "BUCARAMANGA": "BUCARAMANGA", "FUNZA": "FUNZA",
}
BODEGA_A_REGIONAL = {b: r for r, b in REGIONAL_A_BODEGA.items()}
# Perfiles que ven TODAS las regionales (y a los que se les ofrece el dropdown).
PERFILES_GLOBALES_OC = {"ADMIN", "ANALISTA", "COORDINADOR", "CONTROL", "VISUALIZADOR"}


def _normalizar_regional(valor: str) -> Optional[dict]:
    """Dada una regional en cualquiera de los 3 formatos (código CO, nombre de
    ciudad o nombre de bodega), devuelve los sinónimos canónicos, o None si no la
    reconoce. Ignora mayúsculas/espacios."""
    v = (valor or "").strip().upper()
    if not v:
        return None
    if v in CO_A_REGIONAL:                                   # por código CO
        regional = CO_A_REGIONAL[v]
        return {"co": v, "regional": regional,
                "bodega": REGIONAL_A_BODEGA.get(regional, regional)}
    if v in REGIONAL_A_BODEGA:                               # por nombre de ciudad
        co = next((c for c, r in CO_A_REGIONAL.items() if r == v), "")
        return {"co": co, "regional": v, "bodega": REGIONAL_A_BODEGA[v]}
    if v in BODEGA_A_REGIONAL:                               # por nombre de bodega
        regional = BODEGA_A_REGIONAL[v]
        co = next((c for c, r in CO_A_REGIONAL.items() if r == regional), "")
        return {"co": co, "regional": regional, "bodega": v}
    return None


def _sinonimos_regional(valor: str) -> set:
    """Set (en mayúsculas) de todas las formas de escribir la misma regional,
    para comparar contra cualquier campo del documento."""
    norm = _normalizar_regional(valor)
    if not norm:
        return set()
    return {s for s in (norm["co"], norm["regional"], norm["bodega"]) if s}


def _aplicar_filtro_regional(filtro: dict, valor: str) -> None:
    """Agrega al filtro un $or que casa la regional en los dos campos donde puede
    vivir: regional_registro (código CO) y datos_servicio.centro_distribucion
    (nombre de bodega). Cubre documentos viejos sin regional_registro. Si no
    reconoce el valor, deja el filtro intacto."""
    sinonimos = _sinonimos_regional(valor)
    if not sinonimos:
        return
    condiciones = []
    for s in sinonimos:
        condiciones.append({"regional_registro": s})
        condiciones.append({"datos_servicio.centro_distribucion": s})
    filtro["$or"] = condiciones


def _doc_coincide_regional(doc: dict, valor: str) -> bool:
    """True si la regional del documento (en cualquiera de sus campos/formatos)
    coincide con la regional indicada."""
    sinonimos = _sinonimos_regional(valor)
    if not sinonimos:
        return False
    ds = doc.get("datos_servicio") or {}
    valores_doc = {
        str(doc.get("regional_registro", "")).strip().upper(),
        str(ds.get("centro_distribucion", "")).strip().upper(),
    }
    return bool(valores_doc & sinonimos)


# ── Resolución de identidad / autorización ────────────────────────────────────
def _resolver_usuario_bd(usuario: str) -> dict:
    """Resolución LEGACY por nombre de usuario (lo que enviaba el frontend).
    Queda como fallback para módulos que aún no migran a token (telemetría,
    apariencia) y para los tests unitarios. En los endpoints de este router
    NUNCA se ejecuta: la dependencia del router ya seteó el actor del JWT."""
    if not usuario or not str(usuario).strip():
        raise HTTPException(status_code=401, detail="No autenticado")
    u = str(usuario).strip().upper()
    doc = col_usuarios.find_one({"usuario": u})
    if not doc:
        raise HTTPException(status_code=401, detail="Usuario no válido")
    if not doc.get("activo", True):
        raise HTTPException(status_code=403, detail="Usuario inactivo")
    return {
        "usuario": doc["usuario"],
        "perfil": (doc.get("perfil") or "").strip().upper(),
        "regional": doc.get("regional", ""),
        "nombre": doc.get("nombre", ""),
        "id": str(doc["_id"]),
        "clientes_aprobacion": [
            c for c in (doc.get("clientes_aprobacion") or []) if isinstance(c, str)
        ],
    }


def _resolver_usuario(usuario: str) -> dict:
    """Identidad del actor. En este router SIEMPRE la del JWT validado por la
    dependencia (_actor_desde_token → ContextVar): el parámetro `usuario` que
    el frontend siga enviando SE IGNORA — antes la identidad era declarada por
    el cliente y cualquiera suplantaba a un ADMIN con solo conocer su nombre.
    Si no hay actor en contexto (llamadas de otros módulos/tests que aún usan
    el patrón por nombre), cae al lookup legacy."""
    actor = _actor_oc.get()
    if actor is not None:
        return actor
    return _resolver_usuario_bd(usuario)


def _requiere(info: dict, perfiles: set[str], accion: str):
    if info["perfil"] not in perfiles:
        raise HTTPException(
            status_code=403,
            detail=f"Su perfil ({info['perfil']}) no tiene permiso para {accion}.",
        )


# ── Alcance de aprobación por cliente (COORDINADOR/CONTROL) ───────────────────
# El campo `clientes_aprobacion` de baseusuarios limita a qué clientes puede
# aprobar/devolver/rechazar/ver/notificarse un COORDINADOR o CONTROL:
#   [] o ausente (o contiene "TODOS") → SIN restricción (comportamiento histórico)
#   ["FRESENIUS KABI", ...]            → sólo esos clientes (match normalizado)
# ADMIN y el resto de perfiles nunca se restringen por esta vía.
PERFILES_ALCANCE_CLIENTES = {"COORDINADOR", "CONTROL"}


def _alcance_aprobacion(info: dict) -> Optional[List[str]]:
    """None = sin restricción (TODOS); lista normalizada = alcance del usuario."""
    crudo = info.get("clientes_aprobacion") or []
    norm: List[str] = []
    for c in crudo:
        n = norm_cliente_oc(c)
        if n and n not in norm:
            norm.append(n)
    if not norm or "TODOS" in norm:
        return None
    return norm


def _cliente_en_alcance(info: dict, doc: dict) -> bool:
    """True si el usuario puede actuar sobre la solicitud (por su cliente).
    Sólo restringe a COORDINADOR/CONTROL; la restricción de perfil la pone _requiere."""
    if info.get("perfil") not in PERFILES_ALCANCE_CLIENTES:
        return True
    alcance = _alcance_aprobacion(info)
    if alcance is None:
        return True
    cliente = norm_cliente_oc((doc.get("datos_servicio") or {}).get("cliente", ""))
    return cliente in alcance


def _denegar_fuera_de_alcance(info: dict, doc: dict):
    """403 claro cuando la solicitud es de un cliente fuera del alcance del aprobador."""
    if not _cliente_en_alcance(info, doc):
        cliente = (doc.get("datos_servicio") or {}).get("cliente") or "sin cliente"
        raise HTTPException(
            status_code=403,
            detail=f"No tiene al cliente '{cliente}' en su alcance de aprobación de Otros Costos. "
                   "Contacte al administrador si necesita aprobarlo.",
        )


# Clases de caracteres para matchear vocales con/sin acento en regex anclada:
# `datos_servicio.cliente` es texto libre y los docs viejos pueden traer
# minúsculas o acentos ("Ortopédicos Futuro" vs "ORTOPEDICOS FUTURO").
_CLASES_LETRA_OC = {
    "A": "AÁÀÂÄaáàâä", "E": "EÉÈÊËeéèêë", "I": "IÍÌÎÏiíìîï",
    "O": "OÓÒÔÖoóòôö", "U": "UÚÙÛÜuúùûü", "N": "NÑnñ", " ": " ",
}


def _regex_cliente_exacto(cliente: str) -> dict:
    """Filtro Mongo de igualdad insensible a mayúsculas/acentos sobre un cliente."""
    patron = "".join(
        f"[{_CLASES_LETRA_OC[ch]}]" if ch in _CLASES_LETRA_OC else re.escape(ch)
        for ch in norm_cliente_oc(cliente)
    )
    return {"$regex": f"^{patron}$", "$options": "i"}


def _filtro_clientes_alcance(info: dict) -> Optional[dict]:
    """Filtro Mongo {$or: [...]} con los clientes del alcance, o None si no aplica."""
    if info.get("perfil") not in PERFILES_ALCANCE_CLIENTES:
        return None
    alcance = _alcance_aprobacion(info)
    if alcance is None:
        return None
    # Cada cláusula del $or debe ser {campo: condición}; _regex_cliente_exacto
    # devuelve solo la condición ($regex/$options), no la cláusula completa.
    return {"$or": [{"datos_servicio.cliente": _regex_cliente_exacto(c)} for c in alcance]}


# ── Normalización de pedidos Vulcano (spec §4) ────────────────────────────────
def _normalizar_pedidos(texto: str) -> List[str]:
    """Normaliza una lista de pedidos (string) a una lista de strings sin ceros
    a la izquierda, sin duplicados, separando por coma/guion/puntoycoma/espacios."""
    if not texto:
        return []
    partes = re.split(r"[,\-;\s/]+", str(texto))
    out: List[str] = []
    seen: set[str] = set()
    for p in partes:
        digits = re.sub(r"\D", "", p)          # sólo dígitos (descarta caracteres inválidos)
        if not digits:
            continue
        norm = digits.lstrip("0") or "0"        # comparar sin ceros a la izquierda
        if norm not in seen:
            seen.add(norm)
            out.append(norm)
    return out


def _proyeccion_pedido(doc: dict) -> dict:
    """Proyecta un documento de pedidos_medical_historico al formato que necesita
    el módulo de Otros Costos (datos_servicio + referencia al origen)."""
    return {
        "_id_origen": str(doc["_id"]),
        "pedido_vulcano": str(doc.get("pedido_vulcano") or doc.get("codigo_pedido") or ""),
        "cliente": str(doc.get("cliente_origen") or ""),
        "centro_distribucion": str(doc.get("regional") or doc.get("centro_costo") or ""),
        "fecha_servicio": _fecha_a_str(doc.get("fecha_movimiento_historico"))
        or _fecha_a_str(doc.get("fecha_aprobacion"))
        or _fecha_a_str(doc.get("fecha_creacion")),
        "piezas": _a_numero(doc.get("piezas")),
        "peso_real": _a_numero(doc.get("peso_real")),
        "tipo_vehiculo": str(doc.get("tipo_vehiculo") or doc.get("tipo_veh_sicetac") or ""),
        "placa": str(doc.get("placa") or ""),
        "municipio_destino": str(doc.get("municipio_destino") or ""),
        "departamento_destino": str(doc.get("departamento_destino") or ""),
        "transportador": str(doc.get("transportador") or ""),
        "manifiesto": str(doc.get("manifiesto") or ""),
        "total_solicitado": _a_numero(doc.get("total_solicitado")),
        "regional": str(doc.get("regional") or ""),
        "estado_pedido": str(doc.get("estado") or ""),
    }


def _proyeccion_pedido_desde_original(original: dict, doc_fusion: dict) -> dict:
    """Proyecta un original embebido (fusion_info.datos_originales[i]) al formato de
    Otros Costos. Usa los datos INDIVIDUALES del pedido; para campos que solo existen
    a nivel del vehículo fusionado (manifiesto, transportador) usa el documento raíz."""
    oid = str(doc_fusion.get("_id", ""))
    sub = (original.get("consecutivo") or original.get("pedido_vulcano")
           or original.get("codigo_pedido") or "")
    return {
        "_id_origen": f"{oid}#{sub}" if sub else oid,
        "pedido_vulcano": str(original.get("pedido_vulcano") or original.get("codigo_pedido") or ""),
        "cliente": str(original.get("cliente_origen") or doc_fusion.get("cliente_origen") or ""),
        "centro_distribucion": str(original.get("regional") or original.get("centro_costo")
                                   or doc_fusion.get("regional") or ""),
        "fecha_servicio": (_fecha_a_str(original.get("fecha_preaprobado"))
                           or _fecha_a_str(original.get("fecha_pedido_vulcano"))
                           or _fecha_a_str(doc_fusion.get("fecha_movimiento_historico"))
                           or _fecha_a_str(doc_fusion.get("fecha_aprobacion"))
                           or _fecha_a_str(doc_fusion.get("fecha_creacion"))),
        "piezas": _a_numero(original.get("piezas")),
        "peso_real": _a_numero(original.get("peso_real")),
        "tipo_vehiculo": str(original.get("tipo_vehiculo") or original.get("tipo_veh_sicetac")
                             or doc_fusion.get("tipo_vehiculo") or ""),
        "placa": str(original.get("placa") or doc_fusion.get("placa") or ""),
        "municipio_destino": str(original.get("municipio_destino") or ""),
        "departamento_destino": str(original.get("departamento_destino")
                                    or doc_fusion.get("departamento_destino") or ""),
        "transportador": str(doc_fusion.get("transportador") or original.get("transportador") or ""),
        "manifiesto": str(doc_fusion.get("manifiesto") or original.get("manifiesto") or ""),
        "total_solicitado": _a_numero(original.get("total_solicitado")),
        "regional": str(original.get("regional") or doc_fusion.get("regional") or ""),
        "estado_pedido": str(original.get("estado") or doc_fusion.get("estado") or ""),
    }


def _buscar_pedidos_historico(pedidos_norm: List[str]) -> List[dict]:
    """Busca en pedidos_medical_historico los docs cuyo pedido_vulcano/codigo_pedido
    coincide (tolerante a ceros a la izquierda y separadores) con alguno de los
    pedidos normalizados. Regex armado solo con dígitos escapados (sin inyección).

    Si el documento es una planilla FUSIONADA, proyecta SOLO el/los original(es)
    embebido(s) en fusion_info.datos_originales que correspondan al pedido buscado,
    de modo que se traiga la información individual del pedido (sus propias piezas,
    peso, placa, destino, etc.) y no los totales agregados del vehículo fusionado."""
    if not pedidos_norm:
        return []
    condiciones = []
    for n in pedidos_norm:
        patron = rf"(^|[^0-9])0*{re.escape(n)}([^0-9]|$)"
        condiciones.append({"pedido_vulcano": {"$regex": patron}})
        condiciones.append({"codigo_pedido": {"$regex": patron}})
    encontrados: List[dict] = []
    vistos: set[str] = set()
    set_norm = set(pedidos_norm)
    for doc in col_historico_pedidos.find({"$or": condiciones}):
        fusion_info = doc.get("fusion_info") or {}
        datos_originales = (fusion_info.get("datos_originales")
                            if fusion_info.get("es_fusionada") else None)
        if datos_originales:
            # Planilla fusionada: proyectar solo el/los original(es) que coinciden.
            alguno = False
            for original in datos_originales:
                almacenados_orig = _normalizar_pedidos(
                    f"{original.get('pedido_vulcano','')},{original.get('codigo_pedido','')}"
                )
                if set_norm & set(almacenados_orig):
                    sub = (original.get("consecutivo") or original.get("pedido_vulcano")
                           or original.get("codigo_pedido") or "")
                    clave = f"{doc['_id']}#{sub}"
                    if clave in vistos:
                        continue
                    vistos.add(clave)
                    encontrados.append(_proyeccion_pedido_desde_original(original, doc))
                    alguno = True
            if alguno:
                continue
            # Fallback: la fusión coincidió por el pedido concatenado en la raíz, pero
            # ningún original individual coincide (p.ej. sin pedido asignado). Proyectar raíz.
        # No es fusión (o fallback): proyectar el documento top-level.
        almacenados = _normalizar_pedidos(
            f"{doc.get('pedido_vulcano','')},{doc.get('codigo_pedido','')}"
        )
        if set_norm & set(almacenados):                  # confirmar intersección real
            oid = str(doc["_id"])
            if oid in vistos:
                continue
            vistos.add(oid)
            encontrados.append(_proyeccion_pedido(doc))
    return encontrados


# ── Consecutivo {BODEGA}-OC-AAAAMMDD-NNNN ─────────────────────────────────────
# El prefijo es la bodega/regional del creador (YUMBO, FUNZA, ...), igual que en
# SolicitudVehiculos. Una secuencia independiente por regional y día.
def _generar_consecutivo_oc(fecha_col: datetime, regional: str = "") -> str:
    norm = _normalizar_regional(regional)
    bodega = (norm or {}).get("bodega") or "FUNZA"   # fallback FUNZA si no hay regional
    prefijo = f"{bodega}-OC-{fecha_col.strftime('%Y%m%d')}-"
    regex_prefijo = re.compile(rf"^{re.escape(prefijo)}(\d{{4}})$")
    max_n = 0
    for col in (col_activos, col_historico, col_anulados):
        for d in col.find({"consecutivo": {"$regex": f"^{re.escape(prefijo)}"}}, {"consecutivo": 1}):
            m = regex_prefijo.match(str(d.get("consecutivo", "")))
            if m:
                max_n = max(max_n, int(m.group(1)))
    return f"{prefijo}{max_n + 1:04d}"


def _insertar_con_reintento(doc: dict) -> str:
    """Inserta el doc generando consecutivo con reintento ante colisión (concurrencia)."""
    fecha_col = _hoy_colombia()
    ultimo_error = None
    for _ in range(3):
        doc["consecutivo"] = _generar_consecutivo_oc(fecha_col, doc.get("regional_registro", ""))
        try:
            col_activos.insert_one(doc)
            return doc["consecutivo"]
        except DuplicateKeyError as e:
            ultimo_error = e
            continue
    raise HTTPException(status_code=500, detail="No se pudo generar un consecutivo único")


# ── Trazabilidad (spec §11) ───────────────────────────────────────────────────
def _nuevo_movimiento(
    accion: str,
    estado_anterior: Optional[str],
    estado_nuevo: Optional[str],
    info: dict,
    observacion: str = "",
    ip: str = "",
) -> dict:
    return {
        "accion": accion,
        "estado_anterior": estado_anterior,
        "estado_nuevo": estado_nuevo,
        "usuario": info.get("usuario", ""),
        "nombre_usuario": info.get("nombre", ""),
        "rol": info.get("perfil", ""),
        "fecha": _ahora_utc(),
        "observacion": observacion or "",
        "ip": ip or "",
    }


# ── Notificaciones WhatsApp a los actores del flujo ───────────────────────────
# Fire-and-forget: si algo falla (sin celular, plantilla sin aprobar en Meta, error
# de red) solo queda en log y NO rompe la acción del flujo. El celular y el nombre
# se resuelven en `baseusuarios` (mismo patrón que siscore_consultas._notificar_*).
def _normalizar_celular_co(celular: Optional[str]) -> Optional[str]:
    """Convierte un celular a formato internacional Colombia: solo dígitos con 57."""
    if not celular:
        return None
    limpio = "".join(c for c in str(celular) if c.isdigit())
    if not limpio:
        return None
    if not limpio.startswith("57"):
        limpio = "57" + limpio
    return limpio


def _resolver_celular_nombre(usuario: str) -> Optional[tuple]:
    """Lookup único en baseusuarios → (celular_normalizado, nombre) o None."""
    if not usuario or not str(usuario).strip():
        return None
    doc = col_usuarios.find_one({"usuario": str(usuario).strip().upper()})
    if not doc:
        return None
    celular = _normalizar_celular_co(doc.get("celular"))
    if not celular:
        return None
    nombre = (doc.get("nombre") or doc.get("usuario") or "Usuario").strip()
    return (celular, nombre)


def _valor_cop(v) -> str:
    """Formatea un monto como pesos colombianos con punto de miles: 320000 → '320.000'."""
    try:
        return f"{int(round(float(v or 0))):,}".replace(",", ".")
    except (TypeError, ValueError):
        return "0"


def _usuario_cubre_cliente(u: dict, cliente_norm: str) -> bool:
    """True si el usuario (doc crudo de baseusuarios) debe recibir notificaciones
    de `cliente_norm` (ya normalizado). Alcance vacío o con "TODOS" = cubre todo."""
    crudo = u.get("clientes_aprobacion") or []
    alcance = {norm_cliente_oc(c) for c in crudo if isinstance(c, str)}
    alcance.discard("")
    return (not alcance) or ("TODOS" in alcance) or (cliente_norm in alcance)


def _enviar_a_perfil(perfil: str, plantilla: tuple, body_params_fn, *, consecutivo: str,
                     cliente: Optional[str] = None) -> None:
    """Itera los usuarios activos de `perfil` y les envía la plantilla. `body_params_fn`
    recibe (nombre) y devuelve la lista de parámetros del cuerpo ({{1}}, {{2}}, ...).

    `cliente` (opcional): filtra por alcance de aprobación — sólo se notifica a los
    usuarios cuyo `clientes_aprobacion` cubra ese cliente (vacío/"TODOS" = cubre).
    Si nadie lo cubre, se reintenta con los de alcance TODOS del perfil (para que
    ninguna solicitud quede huérfana) dejando warning en el log."""
    try:
        usuarios = list(col_usuarios.find({
            "perfil": perfil,
            "$or": [{"activo": True}, {"activo": {"$exists": False}}],
        }))
        if not usuarios:
            logger.info(f"[NOTIF OC] No hay usuarios activos con perfil {perfil}; no se notifica ({consecutivo}).")
            return
        if cliente:
            cliente_norm = norm_cliente_oc(cliente)
            filtrados = [u for u in usuarios if _usuario_cubre_cliente(u, cliente_norm)]
            if not filtrados:
                filtrados = [u for u in usuarios if _usuario_cubre_cliente(u, "")]
                logger.warning(
                    f"[NOTIF OC] {perfil}: ningún usuario tiene '{cliente}' en su alcance; "
                    f"fallback a los de alcance TODOS ({consecutivo})."
                )
            usuarios = filtrados
        enviadas = 0
        for u in usuarios:
            # (2026-11-24) Interruptor por usuario: quien lo apagó no recibe
            # WhatsApp de Otros Costos aunque tenga el perfil.
            if u.get("notificar_otros_costos") is False:
                logger.info(f"[NOTIF OC] {perfil} {u.get('usuario')} desactivó las notificaciones; se saltea ({consecutivo}).")
                continue
            celular = _normalizar_celular_co(u.get("celular"))
            if not celular:
                logger.info(f"[NOTIF OC] {perfil} {u.get('usuario')} sin celular válido; se saltea ({consecutivo}).")
                continue
            nombre = (u.get("nombre") or u.get("usuario") or perfil.title()).strip()
            res = enviar_template_sync(
                to=celular,
                template_name=plantilla[0],
                language_code=plantilla[1],
                body_params=body_params_fn(nombre),
            )
            if res:
                enviadas += 1
                logger.info(f"[NOTIF OC] WhatsApp OK -> {celular} ({nombre}) | {plantilla[0]} {consecutivo}")
            else:
                logger.warning(f"[NOTIF OC] WhatsApp NO enviado a {celular} ({nombre}) — revisar plantilla '{plantilla[0]}' ({consecutivo}).")
        logger.info(f"[NOTIF OC] {plantilla[0]} {consecutivo}: {enviadas}/{len(usuarios)} {perfil} notificados.")
    except Exception as e:
        logger.error(f"[NOTIF OC] Error en _enviar_a_perfil({perfil}, {plantilla[0]}): {e}")


def _enviar_a_creador(doc: dict, plantilla: tuple, body_params_fn) -> None:
    """Envía la plantilla al OPERATIVO que creó la solicitud (usuario_registro)."""
    try:
        resuelto = _resolver_celular_nombre(doc.get("usuario_registro", ""))
        if not resuelto:
            logger.info(f"[NOTIF OC] Creador sin celular válido; no se notifica ({doc.get('consecutivo', '')}).")
            return
        celular, nombre = resuelto
        res = enviar_template_sync(
            to=celular,
            template_name=plantilla[0],
            language_code=plantilla[1],
            body_params=body_params_fn(nombre),
        )
        if res:
            logger.info(f"[NOTIF OC] WhatsApp OK -> {celular} ({nombre}) | {plantilla[0]} {doc.get('consecutivo','')}")
        else:
            logger.warning(f"[NOTIF OC] WhatsApp NO enviado a {celular} ({nombre}) — revisar plantilla '{plantilla[0]}' ({doc.get('consecutivo','')}).")
    except Exception as e:
        logger.error(f"[NOTIF OC] Error en _enviar_a_creador({plantilla[0]}): {e}")


def _notificar_envio_aprobacion(doc: dict) -> None:
    """→ pendiente_aprobacion: avisa a COORDINADOR/CONTROL. Si el valor supera el
    límite del coordinador, el trámite es de Control; si no, lo ven ambos.
    Sólo se notifica a quien tiene el cliente de la solicitud en su alcance."""
    consec = doc.get("consecutivo", "")
    valor = _valor_cop(doc.get("valor_total", 0))
    cliente = (doc.get("datos_servicio") or {}).get("cliente", "")
    if _a_numero(doc.get("valor_total")) > LIMITE_COORDINADOR:
        _enviar_a_perfil("CONTROL", PLANTILLA_OC_APROBACION, lambda n: [n, consec, valor], consecutivo=consec, cliente=cliente)
    else:
        _enviar_a_perfil("COORDINADOR", PLANTILLA_OC_APROBACION, lambda n: [n, consec, valor], consecutivo=consec, cliente=cliente)
        _enviar_a_perfil("CONTROL", PLANTILLA_OC_APROBACION, lambda n: [n, consec, valor], consecutivo=consec, cliente=cliente)


def _notificar_aprobacion(doc: dict) -> None:
    """→ aprobado: avisa a ANALISTA que debe tramitar en Vulcano."""
    consec = doc.get("consecutivo", "")
    valor = _valor_cop(doc.get("valor_total", 0))
    _enviar_a_perfil("ANALISTA", PLANTILLA_OC_TRAMITE, lambda n: [n, consec, valor], consecutivo=consec)


def _notificar_tramite_ok(doc: dict) -> None:
    """tramite_vulcano → ok: avisa a FINANCIERO que está listo para pagar."""
    consec = doc.get("consecutivo", "")
    valor = _valor_cop(doc.get("valor_total", 0))
    _enviar_a_perfil("FINANCIERO", PLANTILLA_OC_PAGO, lambda n: [n, consec, valor], consecutivo=consec)


def _notificar_pago(doc: dict) -> None:
    """→ pagado: avisa al creador (OPERATIVO) que se pagó su solicitud."""
    consec = doc.get("consecutivo", "")
    valor = _valor_cop(doc.get("valor_total", 0))
    _enviar_a_creador(doc, PLANTILLA_OC_PAGADA, lambda n: [n, consec, valor])


def _notificar_pago_conductor(doc: dict) -> None:
    """→ pagado: avisa al CONDUCTOR con el resumen del pago de su manifiesto.

    El número sale del documento (conductor.telefono, dígitos sin 57); si no hay,
    solo queda en log. Fire-and-forget igual que las demás notificaciones."""
    try:
        conductor = doc.get("conductor") or {}
        celular = _normalizar_celular_co(conductor.get("telefono"))
        if not celular:
            logger.info("[OTROS_COSTOS] Sin teléfono del conductor: no se envía WhatsApp de pago (%s).",
                        doc.get("consecutivo", ""))
            return
        pago = doc.get("pago") or {}
        vdr = pago.get("valor_despues_retenciones")
        params = [
            (conductor.get("nombre") or "Conductor").strip(),
            doc.get("consecutivo", ""),
            doc.get("manifiesto") or (doc.get("datos_servicio") or {}).get("manifiesto") or "(sin manifiesto)",
            f"${_valor_cop(doc.get('valor_total', 0))}",
            f"${_valor_cop(vdr)}" if vdr is not None else "No registrado",
            ((pago.get("observaciones") or "").strip())[:200] or "Ninguna",
        ]
        enviar_template_sync(celular, PLANTILLA_OC_PAGA_COND[0], PLANTILLA_OC_PAGA_COND[1], params)
    except Exception as e:
        logger.warning("[OTROS_COSTOS] Falló el WhatsApp de pago al conductor (%s): %s",
                       doc.get("consecutivo", ""), e)


def _notificar_devolucion(doc: dict, motivo: str) -> None:
    """→ devuelto: avisa al creador con el motivo para que corrija."""
    consec = doc.get("consecutivo", "")
    motivo_texto = (motivo or "")[:200]
    _enviar_a_creador(doc, PLANTILLA_OC_DEVUELTA, lambda n: [n, consec, motivo_texto])


def _notificar_rechazo_anulacion(doc: dict, accion: str, motivo: str) -> None:
    """→ rechazado/anulado: avisa al creador. `accion` = 'rechazada' | 'anulada'."""
    consec = doc.get("consecutivo", "")
    motivo_texto = (motivo or "")[:200]
    _enviar_a_creador(doc, PLANTILLA_OC_RECH_ANUL, lambda n: [n, consec, accion, motivo_texto])


# ── Serialización / visibilidad de datos sensibles ────────────────────────────
def _fecha_a_str(v) -> Optional[str]:
    if isinstance(v, datetime):
        return v.isoformat()
    return v if v is not None else None


def _fecha_ddmmyyyy(v) -> Optional[str]:
    """Fecha en zona Colombia como dd/mm/aaaa (sin hora), para exportar a Excel."""
    if v is None:
        return None
    dt = v
    if isinstance(dt, str):
        try:
            dt = datetime.fromisoformat(dt.replace("Z", "+00:00"))
        except ValueError:
            return dt
        if dt.tzinfo is not None:
            dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
    if isinstance(dt, datetime):
        return (dt - _OFFSET_COLOMBIA).strftime("%d/%m/%Y")
    return None


def _a_numero(v) -> float:
    try:
        if v is None or v == "":
            return 0.0
        return float(v)
    except (TypeError, ValueError):
        return 0.0


def _jsonable(v):
    if isinstance(v, ObjectId):
        return str(v)
    if isinstance(v, datetime):
        return v.isoformat()
    if isinstance(v, list):
        return [_jsonable(x) for x in v]
    if isinstance(v, dict):
        return {k: _jsonable(x) for k, x in v.items()}
    return v


def _aplicar_visibilidad(doc: dict, perfil: str, usuario: Optional[str] = None) -> dict:
    """Enmascara datos bancarios sensibles salvo para ADMIN/FINANCIERO o el dueño
    de la solicitud (que necesita verlos para editarlos).

    El ANALISTA, que tramita en Vulcano las solicitudes aprobadas, ve la **cédula
    del titular** en claro (la necesita para el cruce), pero el **número de cuenta**
    sigue enmascarado para él."""
    if perfil in {"FINANCIERO", "ADMIN"}:
        return doc
    if usuario and doc.get("usuario_registro") == usuario:
        return doc  # el dueño ve sus propios datos bancarios
    db_ = doc.get("datos_bancarios")
    if isinstance(db_, dict):
        db_ = dict(db_)
        db_["numero_cuenta"] = _enmascarar(db_.get("numero_cuenta", ""))
        if perfil != "ANALISTA":
            db_["cedula_titular"] = _enmascarar(db_.get("cedula_titular", ""))
        doc["datos_bancarios"] = db_
    return doc


def _enmascarar(valor: str) -> str:
    s = str(valor or "")
    if len(s) <= 4:
        return "*" * len(s)
    return "*" * (len(s) - 4) + s[-4:]


# Los docs anteriores a 2026-10-01 guardan solo `usuario` (sin `nombre`) en
# creado_por/aprobacion/pago. El nombre real se resuelve desde baseusuarios una
# sola vez por proceso y se inyecta en la respuesta (no se persiste nada).
_cache_nombres: dict = {}


def _nombre_de_usuario(usuario: str) -> str:
    u = str(usuario or "").strip().upper()
    if not u:
        return ""
    if u not in _cache_nombres:
        doc = col_usuarios.find_one({"usuario": u}, {"nombre": 1})
        _cache_nombres[u] = str((doc or {}).get("nombre") or "")
    return _cache_nombres[u]


def _completar_identidades(doc: dict) -> dict:
    """Completa el `nombre` de quien creó/aprobó/pagó docs viejos para que el
    front muestre la persona y no el usuario."""
    creado = doc.get("creado_por")
    creado = creado if isinstance(creado, dict) else {}
    usr_creacion = creado.get("usuario") or doc.get("usuario_registro") or ""
    if usr_creacion and not creado.get("nombre"):
        nombre = _nombre_de_usuario(usr_creacion)
        if nombre:
            doc["creado_por"] = {**creado, "usuario": usr_creacion, "nombre": nombre}
    for campo in ("aprobacion", "pago", "tramite_vulcano_info"):
        sub = doc.get(campo)
        if isinstance(sub, dict) and sub.get("usuario") and not sub.get("nombre"):
            nombre = _nombre_de_usuario(sub["usuario"])
            if nombre:
                sub["nombre"] = nombre
    return doc


def _serializar(doc: Optional[dict], perfil: str, usuario: Optional[str] = None) -> Optional[dict]:
    if doc is None:
        return None
    doc = _aplicar_visibilidad(_jsonable(doc), perfil, usuario)
    _completar_identidades(doc)
    # Los adjuntos viven en el bucket PRIVADO: Mongo guarda la ruta plana y aquí
    # se entrega como URL firmada temporal (el front consume `url` sin cambios).
    adjuntos = doc.get("adjuntos")
    if isinstance(adjuntos, list):
        doc["adjuntos"] = [
            {**a, "url": _url_firmada_adjunto(a.get("url", ""))}
            for a in adjuntos
            if isinstance(a, dict)
        ]
    return doc


# ── Adjuntos: validación, optimización y subida a GCS ─────────────────────────
def _parsear_payload_adjuntos(payload: str, modelo):
    """Los endpoints multipart reciben el modelo como string JSON en un campo Form."""
    try:
        return modelo.model_validate_json(payload)
    except ValidationError as e:
        err = e.errors()[0] if e.errors() else {}
        loc = ".".join(str(x) for x in err.get("loc", []))
        raise HTTPException(status_code=422, detail=f"Payload inválido ({loc}): {err.get('msg', str(e))}")
    except Exception as e:
        raise HTTPException(status_code=422, detail=f"Payload JSON inválido: {str(e)}")


def _tamano_archivo(a: UploadFile) -> int:
    """Tamaño en bytes; respalda a.size calculándolo desde el file handle."""
    if a.size is not None:
        return int(a.size)
    a.file.seek(0, 2)
    tamano = a.file.tell()
    a.file.seek(0)
    return tamano


def _validar_adjuntos(archivos: Optional[List[UploadFile]], existentes: int = 0) -> None:
    archivos = archivos or []
    if not archivos:
        return
    if existentes + len(archivos) > MAX_ADJUNTOS_OC:
        raise HTTPException(
            status_code=422,
            detail=f"Máximo {MAX_ADJUNTOS_OC} adjuntos por solicitud "
                   f"(ya hay {existentes} y se intentan agregar {len(archivos)}).",
        )
    for a in archivos:
        nombre = str(a.filename or "")
        tipo = (a.content_type or "").lower()
        if tipo not in TIPOS_ADJUNTO_OC:
            raise HTTPException(
                status_code=422,
                detail=f"Archivo '{nombre}': tipo no permitido ({tipo or 'desconocido'}). "
                       "Solo imágenes JPG/PNG o PDF.",
            )
        if _tamano_archivo(a) > MAX_TAMANO_ADJUNTO_OC:
            raise HTTPException(
                status_code=422,
                detail=f"Archivo '{nombre}' supera el máximo de "
                       f"{MAX_TAMANO_ADJUNTO_OC // (1024 * 1024)} MB.",
            )


def _optimizar_imagen_oc(archivo: UploadFile) -> BytesIO:
    """Redimensiona y comprime una imagen a WEBP (máx 1200×800, calidad 75)."""
    try:
        imagen = Image.open(archivo.file)
        imagen.thumbnail((1200, 800), Image.Resampling.LANCZOS)
        buffer = BytesIO()
        imagen.save(buffer, format="WEBP", optimize=True, quality=75)
        buffer.seek(0)
        return buffer
    except Exception as e:
        raise HTTPException(status_code=422, detail=f"No se pudo procesar la imagen '{archivo.filename}': {str(e)}")


def _obtener_cliente_storage():
    """Cliente GCS perezoso y compartido (uno por request es caro; patrón de
    rutas/vehiculos.py)."""
    global _cliente_storage
    if _cliente_storage is None:
        _cliente_storage = storage.Client()
    return _cliente_storage


_cliente_storage = None
_RE_URL_PUBLICA_GCS = re.compile(r"^https://storage\.googleapis\.com/[^/]+/")


def _subir_adjunto_gcs(archivo: UploadFile, nombre_blob: str) -> str:
    """Sube un adjunto al bucket privado: imágenes optimizadas como WEBP, PDF tal
    cual. Devuelve la RUTA del blob (OtrosCostos/...); la URL firmada se genera
    únicamente al servir el documento."""
    bucket = _obtener_cliente_storage().bucket(BUCKET_OC)
    ruta = f"{CARPETA_OC}/{nombre_blob}"
    blob = bucket.blob(ruta)
    if (archivo.content_type or "").startswith("image/"):
        blob.upload_from_file(_optimizar_imagen_oc(archivo), content_type="image/webp")
    else:
        archivo.file.seek(0)
        blob.upload_from_file(archivo.file, content_type=archivo.content_type)
    return ruta


def _nombre_adjunto_bucket(consecutivo: str, nombre_original: str, es_imagen: bool) -> str:
    """OtrosCostos/{CONSECUTIVO}/{AAAA-MM-DD}/{uuid8}_{nombre-saneado}.{webp|ext}
    El uuid evita pisar blobs entre sesiones de edición del mismo consecutivo."""
    base = re.sub(r"[^A-Za-z0-9._-]", "_", str(nombre_original or "adjunto"))[:60] or "adjunto"
    if es_imagen:
        base = re.sub(r"\.[A-Za-z0-9]+$", "", base) + ".webp"
    fecha = _hoy_colombia().strftime("%Y-%m-%d")
    return f"{consecutivo}/{fecha}/{uuid4().hex[:8]}_{base}"


def _url_firmada_adjunto(ruta: str) -> str:
    """URL firmada v4 temporal (OC_URL_FIRMADA_MIN) para que el navegador abra
    el adjunto del bucket privado sin exponerlo permanentemente. Defensiva: si
    el signing falla, devuelve la ruta plana — jamás tumba el endpoint."""
    try:
        blob = _obtener_cliente_storage().bucket(BUCKET_OC).blob(
            _RE_URL_PUBLICA_GCS.sub("", str(ruta or ""))
        )
        return blob.generate_signed_url(
            version="v4",
            expiration=timedelta(minutes=OC_URL_FIRMADA_MIN),
            method="GET",
        )
    except Exception as e:
        logger.warning("No se pudo firmar el adjunto %s: %s", ruta, e)
        return ruta


def _eliminar_blob_oc(ruta: str) -> None:
    """Best-effort: borra un blob del bucket a partir de su ruta (tolera URLs
    públicas históricas recortando el prefijo del bucket)."""
    try:
        bucket = _obtener_cliente_storage().bucket(BUCKET_OC)
        bucket.blob(_RE_URL_PUBLICA_GCS.sub("", str(ruta or ""))).delete()
    except Exception as e:
        logger.warning("No se pudo eliminar el adjunto %s: %s", ruta, e)


def _ruta_blob_adjunto(url: str) -> str:
    """Ruta plana del blob a partir de la URL firmada o la ruta guardada en Mongo
    (quita la query de firma ?X-Goog-... y el prefijo del bucket)."""
    return _RE_URL_PUBLICA_GCS.sub("", str(url or "").split("?")[0])


def _subir_adjuntos(archivos: List[UploadFile], consecutivo: str, info: dict) -> List[dict]:
    """Sube todos los adjuntos y devuelve su metadata. Ante un error a mitad de
    tanda revierte los blobs ya subidos para no dejar huérfanos en el bucket."""
    subidos: List[dict] = []
    try:
        for a in archivos:
            es_imagen = (a.content_type or "").startswith("image/")
            url = _subir_adjunto_gcs(a, _nombre_adjunto_bucket(consecutivo, a.filename, es_imagen))
            subidos.append({
                "nombre": str(a.filename or "adjunto"),
                "url": url,
                "content_type": "image/webp" if es_imagen else (a.content_type or "application/octet-stream"),
                "tamano": _tamano_archivo(a),
                "subido_por": info.get("usuario", ""),
                "fecha": _ahora_utc(),
            })
        return subidos
    except Exception as e:
        for adj in subidos:
            _eliminar_blob_oc(adj["url"])
        if isinstance(e, HTTPException):
            raise
        raise HTTPException(status_code=500, detail=f"Error subiendo adjuntos a Google Storage: {str(e)}")


# ── Validaciones (spec §8) ────────────────────────────────────────────────────
def _registrar_aforadores(costos: List["CostoConcepto"]):
    """(2026-11-04) Alimenta el catálogo `aforadores_otros_costos`: cada nombre
    de aforador usado en una solicitud queda disponible para el autocompletar
    del formulario. Upsert idempotente; best-effort (un fallo NO bloquea el
    guardado de la solicitud, sólo queda en log)."""
    try:
        ahora = _ahora_utc()
        for c in costos:
            nombre = (c.aforador or "").strip()
            if not nombre:
                continue
            col_aforadores.update_one(
                {"nombre": nombre},
                {
                    "$setOnInsert": {"nombre": nombre, "creado_en": ahora},
                    "$set": {"ultimo_uso": ahora},
                    "$inc": {"usos": 1},
                },
                upsert=True,
            )
    except Exception as e:
        logger.warning(f"[OTROS_COSTOS] No se pudo registrar aforador(es) en el catálogo: {e}")


def _validar_solicitud(
    datos_servicio: "DatosServicio",
    costos: List["CostoConcepto"],
    datos_bancarios: "DatosBancarios",
    conductor: "Conductor",
    pedido_encontrado: bool,
) -> float:
    """Valida los campos obligatorios. Devuelve valor_total calculado."""
    if not datos_servicio.manifiesto or not str(datos_servicio.manifiesto).strip():
        raise HTTPException(status_code=422, detail="El manifiesto es obligatorio.")
    if not pedido_encontrado and not (datos_servicio.placa or "").strip():
        raise HTTPException(
            status_code=422,
            detail="La placa es obligatoria cuando el pedido no se encuentra en el histórico.",
        )

    if not costos:
        raise HTTPException(status_code=422, detail="Debe agregar al menos un concepto de costo.")
    valor_total = 0.0
    for c in costos:
        if not (c.tipo_costo or "").strip():
            raise HTTPException(status_code=422, detail="Cada concepto debe tener un tipo de costo.")
        if not (c.descripcion or "").strip():
            raise HTTPException(status_code=422, detail="La descripción del costo es obligatoria.")
        if _a_numero(c.valor) <= 0:
            raise HTTPException(status_code=422, detail="El valor de cada costo debe ser mayor que cero.")
        # Cargues y descargues: el proveedor NO es opcional, siempre debe ir una opción.
        if (c.tipo_costo or "").strip().upper() in TIPOS_COSTO_REQUIEREN_PROVEEDOR and not (c.proveedor or "").strip():
            raise HTTPException(
                status_code=422,
                detail="El proveedor es obligatorio en los conceptos de CARGUE y DESCARGUE.",
            )
        # (2026-11-04) Aforador (concepto AFORO): campos opcionales; teléfono 7-15 dígitos.
        if (c.telefono_aforador or "") and not (7 <= len(c.telefono_aforador) <= 15):
            raise HTTPException(
                status_code=422,
                detail="El teléfono del aforador debe tener entre 7 y 15 dígitos.",
            )
        valor_total += _a_numero(c.valor)

    if valor_total <= 0:
        raise HTTPException(status_code=422, detail="El valor solicitado debe ser mayor que cero.")
    if valor_total > LIMITE_VALOR_SOLICITUD:
        raise HTTPException(
            status_code=422,
            detail=f"El valor total (${valor_total:,.0f}) supera el máximo permitido "
                   f"(${LIMITE_VALOR_SOLICITUD:,.0f}).",
        )

    # Bancarios
    if not (datos_bancarios.banco or "").strip():
        raise HTTPException(status_code=422, detail="El banco es obligatorio.")
    doc_banco = _buscar_banco_catalogo(datos_bancarios.banco)
    if not doc_banco:
        raise HTTPException(status_code=422, detail="El banco seleccionado no es válido.")
    # El código se resuelve desde el catálogo (fuente de verdad), no se confía del frontend.
    # Se normaliza también el nombre al canónico del catálogo (p. ej. tildes).
    datos_bancarios.banco = str(doc_banco.get("nombre") or datos_bancarios.banco)
    datos_bancarios.codigo_banco = str(doc_banco.get("codigo", ""))
    if not (datos_bancarios.numero_cuenta or "").strip():
        raise HTTPException(status_code=422, detail="El número de cuenta es obligatorio.")
    ced = re.sub(r"\D", "", datos_bancarios.cedula_titular or "")
    if not ced:
        raise HTTPException(status_code=422, detail="La cédula del titular es obligatoria.")
    if (datos_bancarios.tipo_id_titular or "").strip() not in TIPOS_ID_TITULAR:
        raise HTTPException(status_code=422, detail="El tipo de identificación del titular debe ser CC o NIT.")
    if not (datos_bancarios.nombre_titular or "").strip():
        raise HTTPException(status_code=422, detail="El nombre del titular de la cuenta es obligatorio.")
    if not (conductor.nombre or "").strip():
        raise HTTPException(status_code=422, detail="El nombre del conductor es obligatorio.")

    return round(valor_total, 2)


def _sin_tildes(s: str) -> str:
    """Mayúsculas sin tildes ni espacios extra, para comparar nombres de banco
    ('BANCO DE BOGOTÁ' == 'BANCO DE BOGOTA')."""
    import unicodedata
    n = unicodedata.normalize("NFD", (s or "").upper())
    return "".join(c for c in n if unicodedata.category(c) != "Mn").strip()


def _buscar_banco_catalogo(nombre: str) -> Optional[dict]:
    """Busca el banco en `bancos_otros_costos` de forma insensible a
    mayúsculas/tildes. Devuelve el doc del catálogo (nombre canónico + código)
    o None si no hay match."""
    objetivo = _sin_tildes(nombre)
    for b in col_bancos.find({}, {"nombre": 1, "codigo": 1}):
        if _sin_tildes(b.get("nombre", "")) == objetivo:
            return b
    return None


def _verificar_duplicado_interno(
    pedidos_norm: List[str],
    manifiesto: str,
    costos: List["CostoConcepto"],
    excluir_consecutivo: Optional[str] = None,
) -> List[dict]:
    """Advertencia (no bloqueante) de solicitudes que coincidan en pedido,
    manifiesto, tipo de costo y valor en los últimos 30 días."""
    if not pedidos_norm or not manifiesto:
        return []
    desde = _ahora_utc() - timedelta(days=30)
    tipos = {(c.tipo_costo or "").strip().upper() for c in costos}
    coincidencias: List[dict] = []
    set_norm = set(pedidos_norm)
    for col in (col_activos, col_historico):
        for d in col.find(
            {
                "manifiesto": str(manifiesto).strip(),
                "created_at": {"$gte": desde},
            }
        ):
            if excluir_consecutivo and d.get("consecutivo") == excluir_consecutivo:
                continue
            if not (set_norm & set(d.get("pedidos_normalizados") or [])):
                continue
            doc_tipos = {(c.get("tipo_costo") or "").strip().upper() for c in (d.get("costos") or [])}
            if tipos & doc_tipos:
                coincidencias.append({
                    "consecutivo": d.get("consecutivo"),
                    "estado": d.get("estado"),
                    "created_at": _fecha_a_str(d.get("created_at")),
                })
    return coincidencias


def _doc_por_consecutivo(consecutivo: str) -> tuple[Optional[dict], Optional[object]]:
    """Busca un documento por consecutivo en activos (y devuelve la colección).
    Retorna (doc, coleccion). Si no existe en activos, busca en histórico/anulados."""
    doc = col_activos.find_one({"consecutivo": consecutivo})
    if doc:
        return doc, col_activos
    for col in (col_historico, col_anulados):
        d = col.find_one({"consecutivo": consecutivo})
        if d:
            return d, col
    return None, None


def _scope_lectura(info: dict, historico: bool = False) -> dict:
    """
    Devuelve un sub-filtro Mongo que representa la BANDEJA del perfil: qué
    solicitudes puede ver/listar según el estado actual (el estado ES la etapa
    del flujo). _construir_filtro_listado compone este sub-filtro con los
    filtros del usuario vía $and, así cada perfil solo ve lo que está en 'su'
    paso del proceso.

    Modo histórico (solo lectura/auditoría): sin restricción de bandeja, salvo
    el OPERATIVO que solo ve sus propias solicitudes.
    """
    perfil = info["perfil"]
    usuario = info["usuario"]

    if historico:
        # Histórico = solo lectura/auditoría. Sin restricción de bandeja, salvo
        # el OPERATIVO/DESPACHADOR que ve las de su regional (comportamiento previo)
        # y el COORDINADOR/CONTROL con alcance de clientes restringido.
        if perfil in ("OPERATIVO", "DESPACHADOR"):
            base_hist: dict = {}
            if _normalizar_regional(info.get("regional", "")):
                _aplicar_filtro_regional(base_hist, info["regional"])
            else:
                base_hist = {"usuario_registro": usuario}
            return base_hist
        return _filtro_clientes_alcance(info) or {}

    # Modo activos: la bandeja se deriva del estado.
    if perfil == "ADMIN":
        return {}
    if perfil == "FINANCIERO":
        return {"estado": "aprobado", "tramite_vulcano": "ok"}   # listo para pagar
    if perfil == "ANALISTA":
        return {"estado": "aprobado"}                            # bandeja: trámite
    if perfil in ("CONTROL", "COORDINADOR"):
        bandeja = {"estado": "pendiente_aprobacion"}             # bandeja: aprobación
        alcance = _filtro_clientes_alcance(info)
        return {"$and": [bandeja, alcance]} if alcance else bandeja
    if perfil in ("OPERATIVO", "DESPACHADOR"):
        # Bandeja (puede actuar): borrador/devuelto de su regional (o propias si
        # no tiene regional definida) + seguimiento en SOLO LECTURA de sus
        # propias solicitudes ya enviadas (otros estados activos).
        # DESPACHADOR tiene el mismo tratamiento que OPERATIVO (mismo rol operativo).
        base_regional: dict = {}
        if _normalizar_regional(info.get("regional", "")):
            _aplicar_filtro_regional(base_regional, info["regional"])  # deja {"$or": [...]}
        else:
            logger.warning(
                "[OTROS_COSTOS] %s %s sin regional definida; fallback a solicitudes propias.",
                perfil, usuario,
            )
            base_regional = {"usuario_registro": usuario}

        bandeja = {"$and": [base_regional, {"estado": {"$in": ["borrador", "devuelto"]}}]}
        seguimiento = [
            {"usuario_registro": usuario, "estado": e}
            for e in ("pendiente_aprobacion", "aprobado", "rechazado")
        ]
        return {"$or": [bandeja, *seguimiento]}

    # Perfil no contemplado: sin restricción (defensivo).
    return {}


# ════════════════════════════════════════════════════════════════════════════
# Modelos Pydantic
# ════════════════════════════════════════════════════════════════════════════
def _norm_upper(v):
    """Normaliza texto a MAYÚSCULAS sin espacios en los extremos (para Mongo)."""
    if v is None:
        return v
    return str(v).strip().upper()


def _norm_digitos(v):
    """Deja solo dígitos (para número de cuenta, cédula y teléfono)."""
    if v is None:
        return v
    return re.sub(r"\D", "", str(v))


class CostoConcepto(BaseModel):
    tipo_costo: str = ""
    descripcion: str = ""
    valor: float = 0
    proveedor: str = ""  # opcional por concepto; OBLIGATORIO en CARGUE/DESCARGUE (catálogo `proveedores_otros_costos`)
    oc_proveedor: str = ""  # orden de compra del proveedor; opcional, sólo aplica cuando hay proveedor
    aforador: str = ""  # (2026-11-04) nombre del aforador; opcional, sólo para AFORO (en ese tipo NO se usa proveedor)
    telefono_aforador: str = ""  # (2026-11-04) teléfono del aforador; opcional, sólo dígitos (7-15)

    @field_validator("descripcion", "proveedor", "oc_proveedor", "aforador", mode="before")
    @classmethod
    def _upper(cls, v):
        return _norm_upper(v)

    @field_validator("telefono_aforador", mode="before")
    @classmethod
    def _digitos_tel(cls, v):
        return _norm_digitos(v)


class DatosServicio(BaseModel):
    cliente: str = ""
    centro_distribucion: str = ""
    fecha_servicio: Optional[str] = None
    piezas: float = 0
    peso_real: float = 0
    tipo_vehiculo: str = ""
    placa: str = ""
    municipio_destino: str = ""
    departamento_destino: str = ""
    transportador: str = ""
    manifiesto: str = ""

    @field_validator("placa", "municipio_destino", "departamento_destino", "transportador", "manifiesto", mode="before")
    @classmethod
    def _upper(cls, v):
        return _norm_upper(v)


class DatosBancarios(BaseModel):
    banco: str = ""
    codigo_banco: str = ""
    tipo_cuenta: str = ""
    numero_cuenta: str = ""
    tipo_id_titular: str = ""
    cedula_titular: str = ""
    nombre_titular: str = ""

    @field_validator("nombre_titular", "tipo_id_titular", mode="before")
    @classmethod
    def _upper(cls, v):
        return _norm_upper(v)

    @field_validator("numero_cuenta", "cedula_titular", mode="before")
    @classmethod
    def _digitos(cls, v):
        return _norm_digitos(v)


class Conductor(BaseModel):
    nombre: str = ""
    telefono: str = ""

    @field_validator("nombre", mode="before")
    @classmethod
    def _upper(cls, v):
        return _norm_upper(v)

    @field_validator("telefono", mode="before")
    @classmethod
    def _digitos(cls, v):
        return _norm_digitos(v)


class BuscarPedidosRequest(BaseModel):
    usuario: str
    pedido_vulcano: str


class CrearOtroCostoRequest(BaseModel):
    usuario: str
    enviar: bool = False
    pedido_vulcano_original: str
    pedidos_normalizados: List[str] = Field(default_factory=list)
    pedido_encontrado: bool = True
    motivo_no_encontrado: str = ""
    datos_servicio: DatosServicio
    costos: List[CostoConcepto]
    datos_bancarios: DatosBancarios
    conductor: Conductor = Field(default_factory=Conductor)


class EditarOtroCostoRequest(BaseModel):
    consecutivo: str
    usuario: str
    enviar: bool = False
    # URLs (firmadas o rutas planas) de adjuntos existentes que el usuario quitó
    # del formulario; se comparan por ruta de blob al editar.
    adjuntos_eliminar: Optional[List[str]] = None
    pedido_vulcano_original: Optional[str] = None
    pedidos_normalizados: Optional[List[str]] = None
    pedido_encontrado: Optional[bool] = None
    motivo_no_encontrado: Optional[str] = None
    datos_servicio: Optional[DatosServicio] = None
    costos: Optional[List[CostoConcepto]] = None
    datos_bancarios: Optional[DatosBancarios] = None
    conductor: Optional[Conductor] = None


class AccionConObservacionRequest(BaseModel):
    consecutivo: str
    usuario: str
    observacion: str = ""


class DevolverRequest(AccionConObservacionRequest):
    # Etapa a la que se devuelve: 'operativo' (el creador, como siempre) o
    # 'tramite' (bandeja del ANALISTA, para que corrija su registro en Vulcano
    # sin repetir toda la cadena). Se recuerda en `devolucion_info` el punto de
    # retorno para que quien corrige pueda volver directo.
    devolver_a: Literal["operativo", "tramite"] = "operativo"


class EnviarAprobacionRequest(AccionConObservacionRequest):
    # True = volver DIRECTO a la etapa donde estaba la solicitud cuando se
    # devolvió (la que registró `devolucion_info`), sin repetir las etapas ya
    # validadas. False (default) = recorrer toda la cadena desde aprobación.
    retorno_directo: bool = False


class MarcarTramiteVulcanoRequest(BaseModel):
    consecutivo: str
    usuario: str
    tramite_vulcano: Literal["ok", "pendiente"]
    observacion: str = ""


class RegistrarPagoRequest(BaseModel):
    consecutivo: str
    usuario: str
    estado_pago: str = "PAGADO"
    fecha_pago: Optional[str] = None
    referencia: str = ""
    observaciones: str = ""
    valor_despues_retenciones: Optional[float] = None


class AnularRequest(BaseModel):
    consecutivo: str
    usuario: str
    motivo: str = ""


class VerificarDuplicadoRequest(BaseModel):
    usuario: str
    pedido_vulcano: str
    manifiesto: str = ""
    tipo_costo: str = ""
    valor: float = 0


class ExportarExcelRequest(BaseModel):
    usuario: str
    estado: Optional[str] = None
    area: Optional[str] = None   # (2026-12-16) área del flujo (bandeja por responsable)
    fecha_inicio: Optional[str] = None
    fecha_fin: Optional[str] = None
    pedido: Optional[str] = None
    placa: Optional[str] = None
    manifiesto: Optional[str] = None
    cliente: Optional[str] = None
    regional: Optional[str] = None
    origen: str = "historico"   # "historico" | "activos"


class ExportarPagoRequest(BaseModel):
    """Export del archivo plano bancario: una fila por consecutivo seleccionado."""
    usuario: str
    consecutivos: List[str]


class DevolverDelHistoricoRequest(BaseModel):
    consecutivo: str
    usuario: str
    motivo: str = ""


class VerificarManifiestoRequest(BaseModel):
    usuario: str
    manifiesto: str


# ════════════════════════════════════════════════════════════════════════════
# Endpoints
# ════════════════════════════════════════════════════════════════════════════
@router.get("/tipos-costo")
async def tipos_costo():
    """Causales/tipos de costo para el formulario de Otros Costos.
    Auto-siembra la colección `causales_otros_costos` con el listado por defecto
    la primera vez (si está vacía); desde entonces es editable directamente en Mongo."""
    if col_causales.count_documents({}) == 0:
        col_causales.insert_many([{"nombre": c} for c in CAUSALES_OTROS_COSTOS_DEFAULT])
        logger.info(
            "[CAUSALES OTROS COSTOS] Colección sembrada con %d causales por defecto.",
            len(CAUSALES_OTROS_COSTOS_DEFAULT),
        )
    docs = list(col_causales.find({}, {"_id": 0, "nombre": 1}))
    return [d.get("nombre", "") for d in docs if d.get("nombre")]


@router.get("/bancos")
async def bancos():
    """Bancos para el formulario de Otros Costos (nombre + código bancario).
    Auto-siembra la colección `bancos_otros_costos` con el listado por defecto
    la primera vez (si está vacía); desde entonces es editable directamente en
    Mongo (documentos `{ "nombre": "...", "codigo": "..." }`)."""
    if col_bancos.count_documents({}) == 0:
        col_bancos.insert_many([dict(b) for b in BANCOS_OTROS_COSTOS_DEFAULT])
        logger.info(
            "[BANCOS OTROS COSTOS] Colección sembrada con %d bancos por defecto.",
            len(BANCOS_OTROS_COSTOS_DEFAULT),
        )
    docs = list(col_bancos.find({}, {"_id": 0, "nombre": 1, "codigo": 1}))
    return [
        {"nombre": d.get("nombre", ""), "codigo": str(d.get("codigo", ""))}
        for d in docs if d.get("nombre")
    ]


@router.get("/tipos-cuenta")
async def tipos_cuenta():
    return TIPOS_CUENTA


@router.get("/clientes")
async def clientes():
    """Clientes sugeridos para el campo Cliente del formulario de Otros Costos.
    Auto-siembra la colección `clientes_otros_costos` con el listado por defecto
    la primera vez (si está vacía); desde entonces es editable directamente en Mongo.
    (2026-10-21) Los DESHABILITADOS (`activo: false`) NO se ofrecen en el
    dropdown — se administran desde GestionUsuarios (ver /clientes/completo).
    (2026-10-27) Se MERGEAN los clientes reales de las solicitudes (activos +
    histórico) que falten del catálogo: el dropdown de filtro siempre puede
    alcanzar todo lo que existe, esté o no registrado en el catálogo."""
    if col_clientes.count_documents({}) == 0:
        col_clientes.insert_many([{"nombre": c} for c in CLIENTES_OTROS_COSTOS_DEFAULT])
        logger.info(
            "[CLIENTES OTROS COSTOS] Colección sembrada con %d clientes por defecto.",
            len(CLIENTES_OTROS_COSTOS_DEFAULT),
        )
    docs = list(col_clientes.find({"activo": {"$ne": False}}, {"_id": 0, "nombre": 1}))
    nombres = [d.get("nombre", "").strip() for d in docs if (d.get("nombre") or "").strip()]
    # (2026-10-27) El dropdown de filtro debe alcanzar TODO lo que existe en
    # solicitudes, aunque el catálogo no lo tenga registrado (el cliente se
    # digita libre en el formulario): se mergean los clientes reales de activos
    # + histórico que falten del catálogo (ej: DAVITA COLOMBIA SAS).
    reales = set(n.upper() for n in nombres)
    for col in (col_activos, col_historico):
        for c in col.distinct("datos_servicio.cliente"):
            c = (c or "").strip()
            if c and c.upper() not in reales:
                reales.add(c.upper())
                nombres.append(c)
    return sorted(nombres)


# ── Administración del catálogo de clientes (GestionUsuarios, 2026-10-21) ─────
# El formulario de Otros Costos a veces necesita un cliente que no existe en el
# catálogo. Este apartado permite CREARLO (NIT + nombre) y DESHABILITARLO sin
# tocar Mongo a mano. Documentos: {nombre, nit?, activo, creado_en?}; los
# históricos (sembrados o creados antes del cambio) sin `nit`/`activo` se
# muestran con NIT vacío y como activos.

class ClienteOtroCostoIn(BaseModel):
    """Alta de un cliente del catálogo. `nombre` obligatorio; `nit` opcional
    (informativo, como en proveedores_otros_costos)."""
    nombre: str = Field(..., min_length=1)
    nit: str = ""


class EstadoClienteOtroCostoIn(BaseModel):
    activo: bool


def _sembrar_clientes_si_vacia() -> None:
    if col_clientes.count_documents({}) == 0:
        col_clientes.insert_many([{"nombre": c} for c in CLIENTES_OTROS_COSTOS_DEFAULT])
        logger.info(
            "[CLIENTES OTROS COSTOS] Colección sembrada con %d clientes por defecto.",
            len(CLIENTES_OTROS_COSTOS_DEFAULT),
        )


@router.get("/clientes/completo")
async def clientes_completo():
    """Catálogo COMPLETO de clientes de Otros Costos (apartado de GestionUsuarios):
    nombre + NIT + estado, INCLUYENDO los deshabilitados."""
    _sembrar_clientes_si_vacia()
    docs = col_clientes.find({}, {"nombre": 1, "nit": 1, "activo": 1}).sort("nombre", 1)
    return [
        {
            "id": str(d["_id"]),
            "nombre": d.get("nombre", ""),
            "nit": d.get("nit", ""),
            "activo": d.get("activo", True),
        }
        for d in docs
    ]


@router.post("/clientes/crear", status_code=status.HTTP_201_CREATED)
async def crear_cliente(data: ClienteOtroCostoIn):
    """Crea un cliente del catálogo de Otros Costos (NIT + nombre). El nombre es
    único (case-insensitive); se guarda en mayúsculas como el resto del catálogo."""
    nombre = re.sub(r"\s+", " ", data.nombre).strip().upper()
    if not nombre:
        raise HTTPException(status_code=400, detail="El nombre del cliente es obligatorio.")
    nit = data.nit.strip()
    if col_clientes.find_one({"nombre": {"$regex": f"^{re.escape(nombre)}$", "$options": "i"}}):
        raise HTTPException(status_code=409, detail=f"El cliente «{nombre}» ya existe en el catálogo.")
    resultado = col_clientes.insert_one({
        "nombre": nombre,
        "nit": nit,
        "activo": True,
        "creado_en": datetime.now(timezone.utc),
    })
    return {"id": str(resultado.inserted_id), "nombre": nombre, "nit": nit, "activo": True}


@router.put("/clientes/{id_cliente}/estado")
async def cambiar_estado_cliente(id_cliente: str, data: EstadoClienteOtroCostoIn):
    """Habilita/deshabilita un cliente del catálogo. Deshabilitar NO borra nada:
    el cliente sale del dropdown del formulario, pero los históricos y los
    alcances de aprobación asignados (`clientes_aprobacion`) siguen válidos."""
    if not ObjectId.is_valid(id_cliente):
        raise HTTPException(status_code=400, detail="Identificador de cliente inválido.")
    resultado = col_clientes.update_one(
        {"_id": ObjectId(id_cliente)},
        {"$set": {"activo": data.activo, "actualizado_en": datetime.now(timezone.utc)}},
    )
    if resultado.matched_count == 0:
        raise HTTPException(status_code=404, detail="Cliente no encontrado.")
    return {"id": id_cliente, "activo": data.activo}


@router.get("/proveedores")
async def proveedores():
    """Proveedores para el campo opcional del formulario de Otros Costos.
    Auto-siembra la colección `proveedores_otros_costos` con el listado por
    defecto la primera vez (si está vacía); desde entonces es editable
    directamente en Mongo (documentos `{ "nombre": ..., "nit": ... }`; el NIT
    es informativo, el dropdown sólo usa el nombre)."""
    if col_proveedores.count_documents({}) == 0:
        col_proveedores.insert_many([dict(p) for p in PROVEEDORES_OTROS_COSTOS_DEFAULT])
        logger.info(
            "[PROVEEDORES OTROS COSTOS] Colección sembrada con %d proveedores por defecto.",
            len(PROVEEDORES_OTROS_COSTOS_DEFAULT),
        )
    docs = list(col_proveedores.find({}, {"_id": 0, "nombre": 1}))
    return [d.get("nombre", "") for d in docs if d.get("nombre")]


@router.get("/aforadores")
async def aforadores():
    """(2026-11-04) Nombres de aforadores usados en solicitudes, para el
    autocompletar del campo «Aforador» (concepto AFORO). El catálogo se
    auto-alimenta al crear/editar solicitudes; orden: más usados primero.
    Editable directo en Mongo (documentos `{nombre, usos, ultimo_uso}`)."""
    docs = list(col_aforadores.find({}, {"_id": 0, "nombre": 1}).sort([("usos", -1), ("nombre", 1)]))
    return [d.get("nombre", "") for d in docs if d.get("nombre")]


@router.get("/mi-alcance")
async def mi_alcance(usuario: str = Query(...)):
    """Alcance de aprobación por cliente del usuario que consulta (para el chip
    informativo del frontend). `todos: true` = sin restricción."""
    info = _resolver_usuario(usuario)
    alcance = _alcance_aprobacion(info)
    return {
        "perfil": info["perfil"],
        "todos": alcance is None,
        "clientes": alcance or [],
    }


@router.post("/buscar-pedidos")
async def buscar_pedidos(req: BuscarPedidosRequest):
    _resolver_usuario(req.usuario)  # valida sesión (cualquier perfil puede buscar)
    pedidos_norm = _normalizar_pedidos(req.pedido_vulcano)
    encontrados = _buscar_pedidos_historico(pedidos_norm)
    encontrados_norm = set()
    for e in encontrados:
        encontrados_norm |= set(_normalizar_pedidos(e.get("pedido_vulcano", "")))
    no_encontrados = [p for p in pedidos_norm if p not in encontrados_norm]

    totales = {
        "piezas": sum(_a_numero(e.get("piezas")) for e in encontrados),
        "peso_real": sum(_a_numero(e.get("peso_real")) for e in encontrados),
        "total_solicitado": sum(_a_numero(e.get("total_solicitado")) for e in encontrados),
    }

    # Diferencias entre los pedidos encontrados (cliente, destino, placa, vehículo)
    diferencias = {}
    advertencia = False
    if len(encontrados) > 1:
        for campo in ("cliente", "municipio_destino", "departamento_destino", "placa", "tipo_vehiculo"):
            valores = {str(e.get(campo, "")).strip() for e in encontrados if e.get(campo)}
            valores.discard("")
            if len(valores) > 1:
                diferencias[campo] = sorted(valores)
                advertencia = True

    return {
        "pedido_vulcano_original": req.pedido_vulcano,
        "pedidos_normalizados": pedidos_norm,
        "pedidos_encontrados": encontrados,
        "pedidos_no_encontrados": no_encontrados,
        "pedido_encontrado": len(encontrados) > 0,
        "totales": totales,
        "diferencias": diferencias,
        "advertencia_servicios_diferentes": advertencia,
    }


@router.post("/verificar-duplicado")
async def verificar_duplicado(req: VerificarDuplicadoRequest):
    _resolver_usuario(req.usuario)
    pedidos_norm = _normalizar_pedidos(req.pedido_vulcano)
    costo = CostoConcepto(tipo_costo=req.tipo_costo, valor=req.valor)
    coincidencias = _verificar_duplicado_interno(pedidos_norm, req.manifiesto, [costo])
    return {"posible_duplicado": len(coincidencias) > 0, "coincidencias": coincidencias}


def _manifiestos_usados(manes: List[str]) -> List[dict]:
    """Consulta histórico (+anulados) y devuelve los manifiestos ya usados con su
    consecutivo OC y fecha de pago (para la advertencia de reuso). Un manifiesto
    pagado/anulado ya no puede volver a usarse en una nueva solicitud."""
    usados: List[dict] = []
    vistos: set[str] = set()
    manifiesto_in = [str(m).strip().upper() for m in manes if str(m).strip()]
    if not manifiesto_in:
        return usados
    filtro = {"manifiesto": {"$in": manifiesto_in}}
    proyeccion = {"consecutivo": 1, "manifiesto": 1, "estado": 1, "created_at": 1,
                  "pago.fecha_pago": 1, "usuario_registro": 1}
    for col, origen in ((col_historico, "historico"), (col_anulados, "anulados")):
        for d in col.find(filtro, proyeccion):
            m = str(d.get("manifiesto", "")).strip().upper()
            if m in vistos:
                continue
            vistos.add(m)
            usados.append({
                "manifiesto": m,
                "consecutivo": d.get("consecutivo", ""),
                "estado": d.get("estado", ""),
                "origen": origen,
                "fecha_pago": _fecha_a_str((d.get("pago") or {}).get("fecha_pago")),
                "creado_por": d.get("usuario_registro", ""),
            })
    return usados


@router.post("/verificar-manifiesto")
async def verificar_manifiesto(req: VerificarManifiestoRequest):
    """Advertencia (no bloqueante) al OPERATIVO: manifiestos ya usados en el
    histórico. Un manifiesto pagado no debe volver a usarse."""
    _resolver_usuario(req.usuario)
    manifiesto = str(req.manifiesto or "").strip().upper()
    if not manifiesto:
        return {"manifiesto": "", "ya_usado": False, "usos": []}
    usos = _manifiestos_usados([manifiesto])
    return {"manifiesto": manifiesto, "ya_usado": len(usos) > 0, "usos": usos}


@router.post("/crear")
async def crear_solicitud(
    request: Request,
    payload: str = Form(...),
    archivos: List[UploadFile] = File(default=None),
):
    req = _parsear_payload_adjuntos(payload, CrearOtroCostoRequest)
    info = _resolver_usuario(req.usuario)
    _requiere(info, {"OPERATIVO", "DESPACHADOR", "ADMIN"}, "crear solicitudes")

    archivos = archivos or []
    _validar_adjuntos(archivos)

    if not str(req.pedido_vulcano_original or "").strip():
        raise HTTPException(status_code=422, detail="El pedido de Vulcano es obligatorio.")

    pedidos_norm = req.pedidos_normalizados or _normalizar_pedidos(req.pedido_vulcano_original)
    valor_total = _validar_solicitud(req.datos_servicio, req.costos, req.datos_bancarios, req.conductor, req.pedido_encontrado)
    requiere_control = valor_total > LIMITE_COORDINADOR
    ahora = _ahora_utc()
    estado = "pendiente_aprobacion" if req.enviar else "borrador"
    # (2026-11-04) Los aforadores usados alimentan el catálogo del autocompletar.
    _registrar_aforadores(req.costos)

    obs_creacion = f"Solicitud creada con {len(archivos)} adjunto(s)" if archivos else "Solicitud creada"
    doc = {
        "pedido_vulcano_original": str(req.pedido_vulcano_original).strip(),
        "pedidos_normalizados": pedidos_norm,
        "pedido_encontrado": bool(req.pedido_encontrado),
        "motivo_no_encontrado": _norm_upper(req.motivo_no_encontrado) if req.motivo_no_encontrado else "",
        "datos_servicio": req.datos_servicio.model_dump(),
        "costos": [c.model_dump() for c in req.costos],
        "valor_total": valor_total,
        "requiere_aprobacion_control": requiere_control,
        "datos_bancarios": req.datos_bancarios.model_dump(),
        "conductor": req.conductor.model_dump(),
        "manifiesto": (req.datos_servicio.manifiesto or "").strip(),
        "estado": estado,
        "usuario_registro": info["usuario"],
        "perfil_registro": info["perfil"],
        "regional_registro": info["regional"],
        "creado_por": {
            "usuario": info["usuario"], "nombre": info["nombre"],
            "rol": info["perfil"], "fecha": ahora,
        },
        "aprobacion": {},
        "pago": {},
        "adjuntos": [],
        "historial_movimientos": [
            _nuevo_movimiento("creacion", None, estado, info, obs_creacion, _ip(request))
        ],
        "created_at": ahora,
        "updated_at": ahora,
    }

    consecutivo = _insertar_con_reintento(doc)

    # Subida de adjuntos después del insert (el blob lleva el consecutivo). En
    # hilo aparte para no bloquear el event loop con Pillow/GCS.
    if archivos:
        adjuntos = await asyncio.to_thread(_subir_adjuntos, archivos, consecutivo, info)
        col_activos.update_one({"consecutivo": consecutivo}, {"$set": {"adjuntos": adjuntos}})
        doc["adjuntos"] = adjuntos

    posible_dup = _verificar_duplicado_interno(pedidos_norm, doc["manifiesto"], req.costos, excluir_consecutivo=consecutivo)
    manifiesto_ya_usado = _manifiestos_usados([doc["manifiesto"]]) if doc["manifiesto"] else []

    return {
        "mensaje": "Solicitud creada",
        "consecutivo": consecutivo,
        "estado": estado,
        "valor_total": valor_total,
        "requiere_aprobacion_control": requiere_control,
        "posible_duplicado": len(posible_dup) > 0,
        "duplicados": posible_dup,
        "manifiesto_ya_usado": len(manifiesto_ya_usado) > 0,
        "usos_manifiesto": manifiesto_ya_usado,
        "solicitud": _serializar(doc, info["perfil"], info["usuario"]),
    }


@router.put("/editar")
async def editar_solicitud(
    request: Request,
    payload: str = Form(...),
    archivos: List[UploadFile] = File(default=None),
):
    req = _parsear_payload_adjuntos(payload, EditarOtroCostoRequest)
    info = _resolver_usuario(req.usuario)
    doc, col = _doc_por_consecutivo(req.consecutivo)
    if not doc or col is not col_activos:
        raise HTTPException(status_code=404, detail="Solicitud no encontrada o ya no está activa.")

    estado_actual = doc.get("estado")
    if estado_actual in {"aprobado", "pagado", "anulado"}:
        raise HTTPException(
            status_code=422,
            detail="La solicitud está aprobada/pagada/anulada y no se puede editar.",
        )
    # Permiso: ADMIN, o OPERATIVO/DESPACHADOR dueño
    if info["perfil"] != "ADMIN":
        if info["perfil"] not in ("OPERATIVO", "DESPACHADOR") or doc.get("usuario_registro") != info["usuario"]:
            raise HTTPException(status_code=403, detail="Solo el creador o un administrador pueden editar.")
        # El operativo solo puede editar borrador o devuelto: una vez enviada a
        # aprobación (pendiente_aprobacion) la solicitud pasa al aprobador y ya
        # no le corresponde modificarla.
        if estado_actual not in {"borrador", "devuelto"}:
            raise HTTPException(
                status_code=422,
                detail="La solicitud ya fue enviada a aprobación y no se puede editar. "
                       "Debe ser devuelta para poder modificarla.",
            )

    datos_servicio = req.datos_servicio or DatosServicio(**doc.get("datos_servicio", {}))
    costos = req.costos if req.costos is not None else [CostoConcepto(**c) for c in doc.get("costos", [])]
    datos_bancarios = req.datos_bancarios or DatosBancarios(**doc.get("datos_bancarios", {}))
    conductor = req.conductor or Conductor(**doc.get("conductor", {}))

    valor_total = _validar_solicitud(datos_servicio, costos, datos_bancarios, conductor, doc.get("pedido_encontrado", True))
    requiere_control = valor_total > LIMITE_COORDINADOR
    # (2026-11-04) Sólo si la edición trajo costos (evita inflar `usos` en
    # ediciones que no tocan conceptos).
    if req.costos is not None:
        _registrar_aforadores(costos)

    # Adjuntos: los existentes se conservan salvo los que el usuario quitó del
    # formulario (adjuntos_eliminar, comparados por ruta de blob), y los nuevos
    # se agregan al array (tope total de MAX_ADJUNTOS_OC). Validado antes de
    # cualquier mutación.
    archivos = archivos or []
    adjuntos_actuales = doc.get("adjuntos") or []
    rutas_eliminar = {
        _ruta_blob_adjunto(u) for u in (req.adjuntos_eliminar or []) if str(u or "").strip()
    }
    adjuntos_eliminados = [
        a for a in adjuntos_actuales if _ruta_blob_adjunto(a.get("url", "")) in rutas_eliminar
    ]
    adjuntos_actuales = [
        a for a in adjuntos_actuales if _ruta_blob_adjunto(a.get("url", "")) not in rutas_eliminar
    ]
    _validar_adjuntos(archivos, existentes=len(adjuntos_actuales))

    set_fields = {
        "datos_servicio": datos_servicio.model_dump(),
        "costos": [c.model_dump() for c in costos],
        "valor_total": valor_total,
        "requiere_aprobacion_control": requiere_control,
        "datos_bancarios": datos_bancarios.model_dump(),
        "conductor": conductor.model_dump(),
        "manifiesto": (datos_servicio.manifiesto or "").strip(),
        "updated_at": _ahora_utc(),
    }
    if req.pedido_vulcano_original is not None:
        set_fields["pedido_vulcano_original"] = str(req.pedido_vulcano_original).strip()
        set_fields["pedidos_normalizados"] = req.pedidos_normalizados or _normalizar_pedidos(req.pedido_vulcano_original)
    if req.pedido_encontrado is not None:
        set_fields["pedido_encontrado"] = bool(req.pedido_encontrado)
    if req.motivo_no_encontrado is not None:
        set_fields["motivo_no_encontrado"] = _norm_upper(req.motivo_no_encontrado)

    # Si se solicita enviar a aprobación, transicionar el estado (igual que
    # /enviar-aprobacion). Solo borrador/devuelto pueden enviarse; la validación
    # de completitud ya se hizo arriba con _validar_solicitud().
    nuevo_estado = estado_actual
    if req.enviar:
        if estado_actual not in {"borrador", "devuelto"}:
            raise HTTPException(
                status_code=422,
                detail="Solo se pueden enviar a aprobación solicitudes en borrador o devueltas.",
            )
        nuevo_estado = "pendiente_aprobacion"
        set_fields["estado"] = nuevo_estado
        tipo_mov, motivo = "envio_aprobacion", "Edición y envío a aprobación"
    else:
        tipo_mov, motivo = "edicion", "Edición de la solicitud"

    # Subida de adjuntos nuevos (hilo aparte: Pillow/GCS no bloquean el loop).
    adjuntos_nuevos = []
    if archivos:
        adjuntos_nuevos = await asyncio.to_thread(_subir_adjuntos, archivos, req.consecutivo, info)

    if archivos or adjuntos_eliminados:
        set_fields["adjuntos"] = adjuntos_actuales + adjuntos_nuevos

    movimientos = [_nuevo_movimiento(tipo_mov, estado_actual, nuevo_estado, info, motivo, _ip(request))]
    if adjuntos_nuevos:
        movimientos.append(_nuevo_movimiento(
            "adjuntos", None, None, info,
            f"Se agregaron {len(adjuntos_nuevos)} adjunto(s)", _ip(request),
        ))
    if adjuntos_eliminados:
        nombres = ", ".join(str(a.get("nombre", "")) for a in adjuntos_eliminados)
        movimientos.append(_nuevo_movimiento(
            "adjuntos", None, None, info,
            f"Se eliminaron {len(adjuntos_eliminados)} adjunto(s): {nombres}", _ip(request),
        ))
    col_activos.update_one(
        {"consecutivo": req.consecutivo, "estado": estado_actual},
        {"$set": set_fields, "$push": {"historial_movimientos": {"$each": movimientos}}},
    )
    # Borrado de los blobs eliminados DESPUÉS del update exitoso y best-effort:
    # si falla, queda un huérfano invisible en el bucket (no un adjunto roto).
    for a in adjuntos_eliminados:
        await asyncio.to_thread(_eliminar_blob_oc, a.get("url", ""))
    actualizado = col_activos.find_one({"consecutivo": req.consecutivo})
    # Si la edición envió a aprobación, avisar a COORDINADOR/CONTROL (fire-and-forget).
    if req.enviar and actualizado:
        await asyncio.to_thread(_notificar_envio_aprobacion, actualizado)
    return {"mensaje": "Solicitud actualizada", "estado": nuevo_estado, "solicitud": _serializar(actualizado, info["perfil"], info["usuario"])}


@router.post("/enviar-aprobacion")
async def enviar_aprobacion(req: EnviarAprobacionRequest, request: Request):
    info = _resolver_usuario(req.usuario)
    _requiere(info, {"OPERATIVO", "DESPACHADOR", "ADMIN"}, "enviar solicitudes a aprobación")
    doc = col_activos.find_one({"consecutivo": req.consecutivo})
    if not doc:
        raise HTTPException(status_code=404, detail="Solicitud no encontrada.")
    if doc.get("estado") not in {"borrador", "devuelto"}:
        raise HTTPException(status_code=422, detail="Solo se pueden enviar solicitudes en borrador o devueltas.")

    # Validar que esté completa antes de enviar
    _validar_solicitud(
        DatosServicio(**doc.get("datos_servicio", {})),
        [CostoConcepto(**c) for c in doc.get("costos", [])],
        DatosBancarios(**doc.get("datos_bancarios", {})),
        Conductor(**doc.get("conductor", {})),
        doc.get("pedido_encontrado", True),
    )

    estado_prev = doc.get("estado")
    # Retorno directo: volver a la etapa donde estaba cuando se devolvió (la que
    # registró devolucion_info) en vez de recorrer toda la cadena de nuevo. El
    # que corrige decide: si la corrección cambia algo que las demás etapas deben
    # revisar, envía por la cadena completa (retorno_directo=False).
    dev_info = doc.get("devolucion_info")
    retorno = None
    if req.retorno_directo:
        if not isinstance(dev_info, dict) or not dev_info.get("estado_retorno"):
            raise HTTPException(
                status_code=422,
                detail="La solicitud no tiene una devolución con punto de retorno; envíela por la cadena normal.",
            )
        retorno = dev_info

    ahora = _ahora_utc()
    if retorno:
        estado_nuevo = retorno.get("estado_retorno")
        mov = _nuevo_movimiento("retorno_directo", estado_prev, estado_nuevo, info, req.observacion, _ip(request))
        set_fields = {"estado": estado_nuevo, "updated_at": ahora}
        if estado_nuevo == "aprobado":
            # Restaurar también el trámite que tenía cuando la devolvieron (ej:
            # devuelta por Financiero con trámite OK → vuelve lista para pagar).
            set_fields["tramite_vulcano"] = retorno.get("tramite_retorno") or "pendiente"
    else:
        estado_nuevo = "pendiente_aprobacion"
        mov = _nuevo_movimiento("envio_aprobacion", estado_prev, estado_nuevo, info, req.observacion, _ip(request))
        set_fields = {"estado": estado_nuevo, "updated_at": ahora}
    res = col_activos.update_one(
        {"consecutivo": req.consecutivo, "estado": estado_prev},
        {"$set": set_fields, "$unset": {"devolucion_info": ""},
         "$push": {"historial_movimientos": mov}},
    )
    # Anti-carrera: si otro proceso cambió el estado entre el find y el update.
    if res.matched_count == 0:
        raise HTTPException(
            status_code=409,
            detail="La solicitud cambió de estado (acción simultánea). Recargue e intente de nuevo.",
        )
    # Avisar al actor de la etapa de destino (fire-and-forget).
    doc_actualizado = col_activos.find_one({"consecutivo": req.consecutivo})
    if doc_actualizado:
        if retorno and estado_nuevo == "aprobado" and doc_actualizado.get("tramite_vulcano") == "ok":
            await asyncio.to_thread(_notificar_tramite_ok, doc_actualizado)      # → FINANCIERO
        elif retorno and estado_nuevo == "aprobado":
            await asyncio.to_thread(_notificar_aprobacion, doc_actualizado)      # → ANALISTA
        else:
            await asyncio.to_thread(_notificar_envio_aprobacion, doc_actualizado)
    if retorno:
        return {"mensaje": "Solicitud enviada de vuelta a la etapa que la devolvió", "estado": estado_nuevo}
    return {"mensaje": "Solicitud enviada a aprobación", "estado": estado_nuevo}


def _obtener_y_validar_aprobacion(req, info) -> dict:
    doc = col_activos.find_one({"consecutivo": req.consecutivo})
    if not doc:
        raise HTTPException(status_code=404, detail="Solicitud no encontrada.")
    if doc.get("estado") == "aprobado":
        raise HTTPException(status_code=409, detail="La solicitud ya está aprobada.")
    if doc.get("estado") != "pendiente_aprobacion":
        raise HTTPException(status_code=422, detail="La solicitud no está pendiente de aprobación.")
    valor_total = _a_numero(doc.get("valor_total"))
    if valor_total > LIMITE_COORDINADOR and info["perfil"] not in {"CONTROL", "ADMIN"}:
        raise HTTPException(
            status_code=403,
            detail=f"El valor (${valor_total:,.0f}) supera el límite del coordinador "
                   f"(${LIMITE_COORDINADOR:,.0f}). Requiere aprobación de Control.",
        )
    if info["perfil"] not in {"COORDINADOR", "CONTROL", "ADMIN"}:
        raise HTTPException(status_code=403, detail="Su perfil no puede aprobar solicitudes.")
    _denegar_fuera_de_alcance(info, doc)
    return doc


@router.post("/aprobar")
async def aprobar_solicitud(req: AccionConObservacionRequest, request: Request):
    info = _resolver_usuario(req.usuario)
    doc = _obtener_y_validar_aprobacion(req, info)
    ahora = _ahora_utc()
    aprobacion = {
        "usuario": info["usuario"], "nombre": info["nombre"], "rol": info["perfil"],
        "fecha": ahora, "observacion": req.observacion or "",
    }
    mov = _nuevo_movimiento("aprobacion", doc.get("estado"), "aprobado", info, req.observacion, _ip(request))
    res = col_activos.update_one(
        {"consecutivo": req.consecutivo, "estado": "pendiente_aprobacion"},
        {"$set": {"estado": "aprobado", "aprobacion": aprobacion, "tramite_vulcano": "pendiente", "updated_at": ahora},
         "$push": {"historial_movimientos": mov}},
    )
    if res.matched_count == 0:
        raise HTTPException(status_code=409, detail="La solicitud cambió de estado (acción simultánea).")
    # Avisar a ANALISTA que debe tramitar en Vulcano (fire-and-forget). `doc` trae
    # valor_total y consecutivo de antes del update, que no cambian al aprobar.
    await asyncio.to_thread(_notificar_aprobacion, doc)
    return {"mensaje": "Solicitud aprobada", "estado": "aprobado"}


@router.post("/marcar-tramite-vulcano")
async def marcar_tramite_vulcano(req: MarcarTramiteVulcanoRequest, request: Request):
    """El ANALISTA confirma que el costo fue tramitado en Vulcano.
    Permite avanzar (pendiente→ok) y revertir (ok→pendiente). Solo sobre aprobados."""
    info = _resolver_usuario(req.usuario)
    _requiere(info, {"ANALISTA", "ADMIN"}, "marcar el trámite Vulcano")

    doc = col_activos.find_one({"consecutivo": req.consecutivo})
    if not doc:
        raise HTTPException(status_code=404, detail="Solicitud no encontrada.")
    if doc.get("estado") != "aprobado":
        raise HTTPException(status_code=422, detail="Solo se tramita en Vulcano una solicitud aprobada.")

    ahora = _ahora_utc()
    tramite_info = {
        "usuario": info["usuario"], "nombre": info["nombre"], "rol": info["perfil"],
        "fecha": ahora, "observacion": req.observacion or "",
    }
    mov = _nuevo_movimiento("tramite_vulcano", None, req.tramite_vulcano, info, req.observacion, _ip(request))
    # Si era una devolución dirigida al trámite, al marcar OK el ciclo se
    # completa (vuelve a la bandeja de Financiero): limpiar la marca para que
    # futuros envíos no ofrezcan retorno directo a un punto ya consumido.
    update: dict = {"$set": {"tramite_vulcano": req.tramite_vulcano, "tramite_vulcano_info": tramite_info, "updated_at": ahora}}
    if req.tramite_vulcano == "ok" and isinstance(doc.get("devolucion_info"), dict) \
            and doc.get("devolucion_info", {}).get("etapa") == "tramite":
        update["$unset"] = {"devolucion_info": ""}
        mov["observacion"] = (f"{mov['observacion']} " if mov["observacion"] else "") + "[corrige devolución al trámite]"
    update["$push"] = {"historial_movimientos": mov}
    # Guardar atómicamente SOLO si sigue aprobado (anti-carrera).
    res = col_activos.update_one(
        {"consecutivo": req.consecutivo, "estado": "aprobado"},
        update,
    )
    if res.matched_count == 0:
        raise HTTPException(status_code=409, detail="La solicitud cambió de estado (acción simultánea).")
    # Al marcar OK, avisar a FINANCIERO que está listo para pagar. Al revertir a
    # pendiente no se notifica (lo ve en la app).
    if req.tramite_vulcano == "ok":
        await asyncio.to_thread(_notificar_tramite_ok, doc)
    return {"mensaje": f"Trámite Vulcano marcado como {req.tramite_vulcano}", "tramite_vulcano": req.tramite_vulcano}


@router.post("/devolver")
async def devolver_solicitud(req: DevolverRequest, request: Request):
    info = _resolver_usuario(req.usuario)
    _requiere(info, {"COORDINADOR", "CONTROL", "ADMIN", "ANALISTA", "FINANCIERO"}, "devolver solicitudes")
    if not (req.observacion or "").strip():
        raise HTTPException(status_code=422, detail="El motivo de devolución es obligatorio.")
    doc = col_activos.find_one({"consecutivo": req.consecutivo})
    if not doc:
        raise HTTPException(status_code=404, detail="Solicitud no encontrada.")
    estado_prev = doc.get("estado")
    if estado_prev not in {"pendiente_aprobacion", "aprobado"}:
        raise HTTPException(
            status_code=422,
            detail="Solo se pueden devolver solicitudes pendientes o aprobadas.",
        )
    # Permiso según el estado desde el que se devuelve:
    # - Desde 'pendiente_aprobacion': Coordinador/Control/Admin (los que aprueban).
    # - Desde 'aprobado': Analista/Financiero/Admin (los que tramitan/pagan).
    perfil = info["perfil"]
    if estado_prev == "aprobado":
        permitidos, msg = {"ANALISTA", "FINANCIERO", "ADMIN"}, \
            "Desde 'aprobado' solo Analista/Financiero/Admin pueden devolver."
    else:
        permitidos, msg = {"COORDINADOR", "CONTROL", "ADMIN"}, \
            "Desde 'pendiente' solo Coordinador/Control/Admin pueden devolver."
    if perfil not in permitidos:
        raise HTTPException(status_code=403, detail=msg)
    # El Analista solo puede devolver mientras el trámite Vulcano esté pendiente
    # (su bandeja). Una vez marcó OK, la solicitud pasó a Financiero y ya no le toca.
    if perfil == "ANALISTA" and estado_prev == "aprobado" and doc.get("tramite_vulcano") == "ok":
        raise HTTPException(
            status_code=403,
            detail="El trámite ya fue marcado OK y la solicitud pasó a Financiero; no se puede devolver desde aquí.",
        )
    # Devolución dirigida: al trámite del ANALISTA sólo se puede devolver desde
    # la bandeja de Financiero (aprobada con trámite OK). En cualquier otro
    # estado sería un no-op (ya estaría en la bandeja del Analista).
    if req.devolver_a == "tramite" and not (
        estado_prev == "aprobado" and doc.get("tramite_vulcano") == "ok"
    ):
        raise HTTPException(
            status_code=422,
            detail="Sólo se puede devolver al trámite del Analista una solicitud aprobada "
                   "con trámite Vulcano OK (bandeja de Financiero).",
        )
    # Alcance de clientes: quien no puede aprobar un cliente tampoco lo devuelve
    # (sólo aplica devolviendo desde 'pendiente'; desde 'aprobado' devuelven
    # Analista/Financiero, a los que el alcance no restringe).
    if estado_prev == "pendiente_aprobacion":
        _denegar_fuera_de_alcance(info, doc)

    ahora = _ahora_utc()
    # Punto de retorno: dónde estaba la solicitud y quién la devolvió. Quien
    # corrige puede usarlo en /enviar-aprobacion (retorno_directo) para volver
    # acá sin repetir las etapas ya validadas.
    devolucion_info = {
        "etapa": req.devolver_a,
        "estado_retorno": estado_prev,
        "tramite_retorno": doc.get("tramite_vulcano"),
        "devuelto_por": {"usuario": info["usuario"], "nombre": info["nombre"], "rol": perfil},
        "fecha": ahora,
        "motivo": req.observacion,
    }
    mov = _nuevo_movimiento("devolucion", estado_prev, "devuelto", info, req.observacion, _ip(request))
    mov["devuelto_a"] = req.devolver_a
    set_fields = {"devolucion_info": devolucion_info, "updated_at": ahora}
    if req.devolver_a == "tramite":
        # La solicitud SE QUEDA en 'aprobado' y el trámite vuelve a 'pendiente':
        # cae en la bandeja del ANALISTA para que corrija su registro en Vulcano.
        # Al marcar OK de nuevo vuelve naturalmente a Financiero (retorno directo).
        mov["estado_nuevo"] = "aprobado"
        set_fields["tramite_vulcano"] = "pendiente"
        estado_resultado = "aprobado"
    else:
        set_fields["estado"] = "devuelto"
        # Al devolver desde 'aprobado', resetear el trámite Vulcano para que el
        # analista lo revise de nuevo al reaprobar (/aprobar también lo resetea).
        if estado_prev == "aprobado":
            set_fields["tramite_vulcano"] = "pendiente"
        estado_resultado = "devuelto"
    res = col_activos.update_one(
        {"consecutivo": req.consecutivo, "estado": estado_prev},
        {"$set": set_fields, "$push": {"historial_movimientos": mov}},
    )
    # Anti-carrera: si otro proceso cambió el estado entre el find y el update.
    if res.matched_count == 0:
        raise HTTPException(
            status_code=409,
            detail="La solicitud cambió de estado (acción simultánea). Recargue e intente de nuevo.",
        )
    if req.devolver_a == "tramite":
        # Avisar al ANALISTA que tiene la solicitud de vuelta en su bandeja
        # (fire-and-forget; misma plantilla del flujo normal).
        await asyncio.to_thread(_notificar_aprobacion, doc)
    else:
        # Avisar al creador con el motivo para que corrija (fire-and-forget).
        await asyncio.to_thread(_notificar_devolucion, doc, req.observacion)
    return {"mensaje": "Solicitud devuelta", "estado": estado_resultado, "devuelto_a": req.devolver_a}


@router.post("/rechazar")
async def rechazar_solicitud(req: AccionConObservacionRequest, request: Request):
    info = _resolver_usuario(req.usuario)
    _requiere(info, {"COORDINADOR", "CONTROL", "ADMIN"}, "rechazar solicitudes")
    if not (req.observacion or "").strip():
        raise HTTPException(status_code=422, detail="El motivo de rechazo es obligatorio.")
    doc = col_activos.find_one({"consecutivo": req.consecutivo})
    if not doc:
        raise HTTPException(status_code=404, detail="Solicitud no encontrada.")
    if doc.get("estado") in {"rechazado", "pagado", "anulado"}:
        raise HTTPException(status_code=422, detail="La solicitud no se puede rechazar en su estado actual.")
    # Alcance de clientes: mismas reglas que aprobar (ADMIN pasa siempre).
    _denegar_fuera_de_alcance(info, doc)
    estado_prev = doc.get("estado")
    mov = _nuevo_movimiento("rechazo", estado_prev, "rechazado", info, req.observacion, _ip(request))
    col_activos.update_one(
        {"consecutivo": req.consecutivo, "estado": estado_prev},
        {"$set": {"estado": "rechazado", "updated_at": _ahora_utc()},
         "$push": {"historial_movimientos": mov}},
    )
    # Avisar al creador del rechazo con el motivo (fire-and-forget).
    await asyncio.to_thread(_notificar_rechazo_anulacion, doc, "rechazada", req.observacion)
    return {"mensaje": "Solicitud rechazada", "estado": "rechazado"}


def _mover_documento(doc: dict, col_destino, col_origen=None) -> None:
    """Mueve el doc de col_origen (default: col_activos) a col_destino
    (patrón delete-first + insert idempotente)."""
    if col_origen is None:
        col_origen = col_activos
    col_destino.delete_one({"_id": doc["_id"]})
    col_destino.insert_one(doc)
    col_origen.delete_one({"_id": doc["_id"]})


@router.post("/registrar-pago")
async def registrar_pago(req: RegistrarPagoRequest, request: Request):
    info = _resolver_usuario(req.usuario)
    _requiere(info, {"FINANCIERO", "ADMIN"}, "registrar pagos")

    doc = col_activos.find_one({"consecutivo": req.consecutivo})
    if not doc:
        # ¿ya está pagada en el histórico?
        if col_historico.find_one({"consecutivo": req.consecutivo, "estado": "pagado"}):
            raise HTTPException(status_code=409, detail="La solicitud ya está pagada.")
        raise HTTPException(status_code=404, detail="Solicitud no encontrada.")
    if doc.get("estado") == "pagado":
        raise HTTPException(status_code=409, detail="La solicitud ya está pagada.")
    if doc.get("estado") != "aprobado":
        raise HTTPException(status_code=422, detail="Solo se puede pagar una solicitud aprobada.")
    if doc.get("tramite_vulcano") != "ok":
        raise HTTPException(status_code=422, detail="La solicitud aún no ha sido tramitada en Vulcano.")

    ahora = _ahora_utc()
    estado_prev = doc.get("estado")
    valor_vdr = req.valor_despues_retenciones
    if valor_vdr is not None and valor_vdr <= 0:
        raise HTTPException(status_code=422, detail="El valor tras retenciones debe ser mayor que cero.")
    pago = {
        "usuario": info["usuario"], "nombre": info["nombre"], "rol": info["perfil"],
        "estado_pago": (req.estado_pago or "PAGADO").strip().upper(),
        "fecha_pago": ahora,
        "fecha_pago_ingresada": req.fecha_pago or None,
        "referencia": req.referencia or "",
        "observaciones": req.observaciones or "",
        "valor_despues_retenciones": valor_vdr,
    }
    mov_pago = _nuevo_movimiento("registro_pago", estado_prev, "pagado", info, req.observaciones, _ip(request))
    # Guardar atómicamente el pago SOLO si sigue aprobada (anti-doble-pago). Los
    # campos top-level (Referencia_bancaria / valor_despues_retenciones) se setean
    # igual que en /importar-pago para que el histórico sea uniforme en ambas vías.
    set_pago = {"estado": "pagado", "pago": pago, "Referencia_bancaria": req.referencia or "",
                "updated_at": ahora}
    if valor_vdr is not None:
        set_pago["valor_despues_retenciones"] = valor_vdr
    res = col_activos.update_one(
        {"consecutivo": req.consecutivo, "estado": "aprobado", "tramite_vulcano": "ok"},
        {"$set": set_pago,
         "$push": {"historial_movimientos": mov_pago}},
    )
    if res.matched_count == 0:
        raise HTTPException(status_code=409, detail="La solicitud cambió de estado (acción simultánea).")

    doc_final = col_activos.find_one({"consecutivo": req.consecutivo})
    # Avisar al creador (OPERATIVO) y al CONDUCTOR (resumen del pago) que se pagó,
    # fire-and-forget, antes de moverla al histórico.
    if doc_final:
        await asyncio.to_thread(_notificar_pago, doc_final)
        await asyncio.to_thread(_notificar_pago_conductor, doc_final)
    # Registrar el paso al histórico y mover
    mov_hist = _nuevo_movimiento("paso_historico", "pagado", "pagado", info, "Paso al histórico", _ip(request))
    col_activos.update_one({"consecutivo": req.consecutivo}, {"$push": {"historial_movimientos": mov_hist}})
    doc_final = col_activos.find_one({"consecutivo": req.consecutivo})
    _mover_documento(doc_final, col_historico)
    return {"mensaje": "Pago registrado y solicitud movida al histórico", "estado": "pagado"}


@router.post("/anular")
async def anular_solicitud(req: AnularRequest, request: Request):
    info = _resolver_usuario(req.usuario)
    doc, col = _doc_por_consecutivo(req.consecutivo)
    if not doc:
        raise HTTPException(status_code=404, detail="Solicitud no encontrada.")
    # Autorización: ADMIN anula cualquier solicitud (no anulada). OPERATIVO sólo
    # puede anular SUS PROPIAS solicitudes en borrador o devueltas (2026-10-28).
    if info["perfil"] == "ADMIN":
        pass
    elif info["perfil"] == "OPERATIVO":
        if doc.get("usuario_registro") != info["usuario"]:
            raise HTTPException(status_code=403, detail="Como OPERATIVO sólo puedes anular tus propias solicitudes.")
        if doc.get("estado") not in ("borrador", "devuelto"):
            raise HTTPException(status_code=403, detail="Como OPERATIVO sólo puedes anular solicitudes en estado Borrador o Devuelta.")
    else:
        raise HTTPException(status_code=403, detail="Sólo ADMIN (u OPERATIVO sobre sus borradores/devueltas) puede anular solicitudes.")
    if doc.get("estado") == "anulado":
        raise HTTPException(status_code=409, detail="La solicitud ya está anulada.")

    estado_prev = doc.get("estado")
    ahora = _ahora_utc()
    mov = _nuevo_movimiento("anulacion", estado_prev, "anulado", info, req.motivo, _ip(request))
    if col is col_activos:
        col_activos.update_one(
            {"consecutivo": req.consecutivo},
            {"$set": {"estado": "anulado", "motivo_anulacion": req.motivo or "",
                      "anulado_por": info["usuario"], "fecha_anulacion": ahora, "updated_at": ahora},
             "$push": {"historial_movimientos": mov}},
        )
        doc_final = col_activos.find_one({"consecutivo": req.consecutivo})
        _mover_documento(doc_final, col_anulados)
    else:
        # Ya estaba en histórico/anulados: sólo se marca (no se mueve de colección)
        col.update_one(
            {"consecutivo": req.consecutivo},
            {"$set": {"estado": "anulado", "motivo_anulacion": req.motivo or "",
                      "anulado_por": info["usuario"], "fecha_anulacion": ahora, "updated_at": ahora},
             "$push": {"historial_movimientos": mov}},
        )
    # Avisar al creador de la anulación con el motivo (fire-and-forget).
    await asyncio.to_thread(_notificar_rechazo_anulacion, doc, "anulada", req.motivo)
    return {"mensaje": "Solicitud anulada", "estado": "anulado"}


def _ip(request: Request) -> str:
    try:
        return request.client.host if request and request.client else ""
    except Exception:
        return ""


def _filtro_area_oc(area: str) -> dict:
    """Filtro de bandeja por ÁREA del flujo — quién tiene la pelota HOY (2026-12-16).
    Mismo criterio del tablero de indicadores (rutas/indicadores_otros_costos.py):
    la devolución dirigida al trámite deja la solicitud en manos del ANALISTA,
    y una aprobada se parte por tramite_vulcano entre Analista y Financiero.
    ValueError si el área no es una de las cuatro."""
    if area == "operativo":
        return {"$or": [
            {"estado": "borrador"},
            # Devuelta al creador (sin devolucion_info o devuelta al operativo):
            # $ne también matchea docs viejos sin el campo.
            {"estado": "devuelto", "devolucion_info.etapa": {"$ne": "tramite"}},
        ]}
    if area == "aprobacion":
        return {"estado": "pendiente_aprobacion"}
    if area == "tramite":
        return {"$or": [
            {"estado": "aprobado", "tramite_vulcano": {"$ne": "ok"}},
            {"estado": "devuelto", "devolucion_info.etapa": "tramite"},
        ]}
    if area == "pago":
        return {"estado": "aprobado", "tramite_vulcano": "ok"}
    raise ValueError(f"Área no válida: {area}")


def _construir_filtro_listado(
    info: dict,
    estado: Optional[str],
    fecha_inicio: Optional[str],
    fecha_fin: Optional[str],
    pedido: Optional[str],
    placa: Optional[str],
    manifiesto: Optional[str],
    cliente: Optional[str],
    regional: Optional[str] = None,
    historico: bool = False,
    area: Optional[str] = None,
) -> dict:
    # Filtros del usuario, acumulados APARTE para componerlos con el scope del
    # perfil vía $and. Así el $or de la bandeja de un perfil no se pisa con el
    # $or del filtro regional ni con un estado que elija el usuario.
    filtros: dict = {}
    # Descartar documentos huérfanos/incompletos (sin consecutivo) que pudieran existir.
    filtros["consecutivo"] = {"$exists": True}
    # (2026-12-16) Filtro por ÁREA del flujo (bandeja del frontend). Se compone
    # como una condición más del $and con el scope — nunca lo bypassée.
    if area:
        try:
            filtros.update(_filtro_area_oc(str(area).strip().lower()))
        except ValueError:
            raise HTTPException(
                status_code=400,
                detail="Área no válida. Use: operativo, aprobacion, tramite o pago.",
            )
    # Dropdown de regional: solo lo aplican los perfiles globales (evita que un
    # OPERATIVO/FINANCIERO bypassée su scope inyectando ?regional=...).
    if regional and info["perfil"] in PERFILES_GLOBALES_OC:
        _aplicar_filtro_regional(filtros, regional)

    if estado:
        filtros["estado"] = estado
    if pedido:
        pnorm = _normalizar_pedidos(pedido)
        if len(pnorm) == 1:
            filtros["pedidos_normalizados"] = pnorm[0]
        elif pnorm:
            filtros["pedidos_normalizados"] = {"$in": pnorm}
    if placa:
        filtros["datos_servicio.placa"] = str(placa).strip().upper()
    if manifiesto:
        filtros["manifiesto"] = str(manifiesto).strip()
    if cliente:
        filtros["datos_servicio.cliente"] = {"$regex": re.escape(str(cliente).strip()), "$options": "i"}
    if fecha_inicio or fecha_fin:
        rango = {}
        if fecha_inicio:
            rango["$gte"] = datetime.strptime(fecha_inicio, "%Y-%m-%d") + _OFFSET_COLOMBIA
        if fecha_fin:
            rango["$lt"] = datetime.strptime(fecha_fin, "%Y-%m-%d") + timedelta(days=1) + _OFFSET_COLOMBIA
        filtros["created_at"] = rango

    scope = _scope_lectura(info, historico=historico)
    if not scope:
        return filtros                 # ADMIN (o histórico no operativo): sin $and
    return {"$and": [scope, filtros]}


@router.get("/")
async def listar_activos(
    request: Request,
    usuario: str = Query(...),
    estado: Optional[str] = Query(None),
    area: Optional[str] = Query(None, description="Área del flujo: operativo | aprobacion | tramite | pago"),
    fecha_inicio: Optional[str] = Query(None),
    fecha_fin: Optional[str] = Query(None),
    pedido: Optional[str] = Query(None),
    placa: Optional[str] = Query(None),
    manifiesto: Optional[str] = Query(None),
    cliente: Optional[str] = Query(None),
    regional: Optional[str] = Query(None),
    skip: int = Query(0, ge=0),
    limit: int = Query(50, ge=1, le=500),
):
    info = _resolver_usuario(usuario)
    filtro = _construir_filtro_listado(info, estado, fecha_inicio, fecha_fin, pedido, placa, manifiesto, cliente, regional, historico=False, area=area)
    total = col_activos.count_documents(filtro)
    cursor = col_activos.find(filtro).sort("created_at", -1).skip(skip).limit(limit)
    items = [_serializar(d, info["perfil"], info["usuario"]) for d in cursor]
    return {"total": total, "skip": skip, "limit": limit, "items": items}


@router.get("/pagables")
async def listar_pagables(
    usuario: str = Query(...),
    fecha_inicio: Optional[str] = Query(None),
    fecha_fin: Optional[str] = Query(None),
    pedido: Optional[str] = Query(None),
    placa: Optional[str] = Query(None),
    manifiesto: Optional[str] = Query(None),
    cliente: Optional[str] = Query(None),
    regional: Optional[str] = Query(None),
):
    """Todos los consecutivos listos para el archivo bancario (aprobados + trámite
    Vulcano OK) según los filtros del usuario, SIN paginar. Lo usa el botón
    "Seleccionar todos" del frontend para marcar de una vez los que están en
    otras páginas. FINANCIERO/ADMIN únicamente."""
    info = _resolver_usuario(usuario)
    _requiere(info, {"FINANCIERO", "ADMIN"}, "listar pagables")

    filtro = _construir_filtro_listado(
        info, "aprobado", fecha_inicio, fecha_fin, pedido, placa, manifiesto, cliente, regional,
        historico=False,
    )
    cond_pagable = {"tramite_vulcano": "ok"}
    if "$and" in filtro:
        filtro["$and"].append(cond_pagable)
    else:
        filtro = {"$and": [filtro, cond_pagable]}

    docs = list(col_activos.find(filtro, {"consecutivo": 1, "valor_total": 1}).sort("created_at", -1))
    consecutivos = [d["consecutivo"] for d in docs if d.get("consecutivo")]
    return {
        "total": len(consecutivos),
        "consecutivos": consecutivos,
        "valor_total": sum(_a_numero(d.get("valor_total")) for d in docs if d.get("consecutivo")),
    }


@router.get("/historico")
async def listar_historico(
    request: Request,
    usuario: str = Query(...),
    estado: Optional[str] = Query(None),
    fecha_inicio: Optional[str] = Query(None),
    fecha_fin: Optional[str] = Query(None),
    pedido: Optional[str] = Query(None),
    placa: Optional[str] = Query(None),
    manifiesto: Optional[str] = Query(None),
    cliente: Optional[str] = Query(None),
    regional: Optional[str] = Query(None),
    skip: int = Query(0, ge=0),
    limit: int = Query(50, ge=1, le=500),
):
    info = _resolver_usuario(usuario)
    # FINANCIERO ve todo el histórico (pagadas); OPERATIVO, las de su regional; el resto, todas.
    filtro = _construir_filtro_listado(info, estado, fecha_inicio, fecha_fin, pedido, placa, manifiesto, cliente, regional, historico=True)
    total = col_historico.count_documents(filtro)
    cursor = col_historico.find(filtro).sort("created_at", -1).skip(skip).limit(limit)
    items = [_serializar(d, info["perfil"], info["usuario"]) for d in cursor]
    return {"total": total, "skip": skip, "limit": limit, "items": items}


def _obtener_detalle(consecutivo: str, info: dict, col):
    doc = col.find_one({"consecutivo": consecutivo})
    if not doc:
        raise HTTPException(status_code=404, detail="Solicitud no encontrada.")
    # Scope de detalle
    perfil = info["perfil"]
    if perfil in ("OPERATIVO", "DESPACHADOR"):
        # OPERATIVO/DESPACHADOR ve el detalle de cualquier solicitud de su
        # regional; si no tiene regional definida, solo las propias (mismo
        # fallback que el listado).
        if _normalizar_regional(info.get("regional", "")):
            if not _doc_coincide_regional(doc, info["regional"]):
                raise HTTPException(status_code=403, detail="No tiene acceso a esta solicitud.")
        elif doc.get("usuario_registro") != info["usuario"]:
            raise HTTPException(status_code=403, detail="No tiene acceso a esta solicitud.")
    if perfil == "FINANCIERO" and doc.get("estado") not in {"aprobado", "pagado"}:
        raise HTTPException(status_code=403, detail="No tiene acceso a esta solicitud.")
    return _serializar(doc, perfil, info.get("usuario"))


@router.get("/{consecutivo}")
async def obtener_detalle_activo(consecutivo: str, usuario: str = Query(...)):
    info = _resolver_usuario(usuario)
    return _obtener_detalle(consecutivo, info, col_activos)


@router.get("/historico/{consecutivo}")
async def obtener_detalle_historico(consecutivo: str, usuario: str = Query(...)):
    info = _resolver_usuario(usuario)
    return _obtener_detalle(consecutivo, info, col_historico)


@router.post("/exportar-excel")
async def exportar_excel(req: ExportarExcelRequest):
    import io
    from openpyxl import Workbook
    from openpyxl.styles import Alignment, Border, Font, PatternFill, Side

    info = _resolver_usuario(req.usuario)
    col = col_historico if req.origen != "activos" else col_activos
    filtro = _construir_filtro_listado(
        info, req.estado, req.fecha_inicio, req.fecha_fin, req.pedido, req.placa, req.manifiesto, req.cliente, req.regional,
        historico=(req.origen != "activos"),
        area=req.area,
    )

    docs = list(col.find(filtro).sort("created_at", -1).limit(5000))

    wb = Workbook()
    ws = wb.active
    ws.title = "Otros Costos"

    columnas = [
        "Consecutivo", "Pedido Vulcano", "Cliente", "Placa", "Manifiesto",
        "Tipo de Costo", "Descripción", "Proveedor", "OC Proveedor",
        "Aforador", "Teléfono Aforador", "Valor",
        "Valor Despues Retenciones",
        "Usuario Creación", "Usuario Aprobación",
        "Rol Aprobación", "Usuario Pago", "Estado Final", "Fecha Creación",
        "Fecha Aprobación", "Fecha Pago",
    ]
    header_font = Font(bold=True, color="FFFFFF")
    header_fill = PatternFill(start_color="004d40", end_color="004d40", fill_type="solid")
    thin = Border(*(Side(style="thin"),) * 4)
    for i, c in enumerate(columnas, 1):
        cell = ws.cell(row=1, column=i, value=c)
        cell.font = header_font
        cell.fill = header_fill
        cell.border = thin
        cell.alignment = Alignment(horizontal="center")

    enmascarar = info["perfil"] not in {"FINANCIERO", "ADMIN"}
    fila_excel = 2
    for d in docs:
        ds = d.get("datos_servicio", {}) or {}
        costos = d.get("costos", []) or []
        aprob = d.get("aprobacion", {}) or {}
        pago = d.get("pago", {}) or {}
        # Una fila POR CONCEPTO de costo (ej: BUCARAMANGA-OC-...-0001 con AFORO y
        # DESCARGUE → 2 filas). El «Valor Despues Retenciones» (dato de la
        # solicitud, no del concepto) va SOLO en la primera fila del grupo para no
        # duplicarlo al sumar en el Excel. Solicitudes sin conceptos generan una
        # fila con el tipo vacío (como antes).
        conceptos = [
            {
                "tipo": (c.get("tipo_costo") or "").strip(),
                "descripcion": (c.get("descripcion") or "").strip(),
                "proveedor": (c.get("proveedor") or "").strip(),
                "oc_proveedor": (c.get("oc_proveedor") or "").strip(),
                "aforador": (c.get("aforador") or "").strip(),
                "telefono_aforador": (c.get("telefono_aforador") or "").strip(),
                "valor": _a_numero(c.get("valor")),
            }
            for c in costos
        ] or [{"tipo": "", "descripcion": "", "proveedor": "", "oc_proveedor": "", "aforador": "", "telefono_aforador": "", "valor": 0}]
        for idx, concepto in enumerate(conceptos):
            fila = [
                d.get("consecutivo", ""),
                d.get("pedido_vulcano_original", ""),
                ds.get("cliente", ""),
                ds.get("placa", ""),
                d.get("manifiesto", ""),
                concepto["tipo"],
                concepto["descripcion"],
                concepto["proveedor"],
                concepto["oc_proveedor"],
                concepto["aforador"],
                concepto["telefono_aforador"],
                concepto["valor"],
                d.get("valor_despues_retenciones") if idx == 0 else None,
                (d.get("creado_por", {}) or {}).get("usuario", ""),
                aprob.get("usuario", ""),
                aprob.get("rol", ""),
                pago.get("usuario", ""),
                d.get("estado", ""),
                _fecha_ddmmyyyy(d.get("created_at")),
                _fecha_ddmmyyyy(aprob.get("fecha")),
                _fecha_ddmmyyyy(pago.get("fecha_pago")),
            ]
            for i, v in enumerate(fila, 1):
                ws.cell(row=fila_excel, column=i, value=v).border = thin
            fila_excel += 1

    output = io.BytesIO()
    wb.save(output)
    output.seek(0)
    return Response(
        content=output.read(),
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": "attachment; filename=otros_costos.xlsx"},
    )


# ── Archivo plano bancario (FINANCIERO/ADMIN) ─────────────────────────────────
# Formato de carga bancaria: una fila por consecutivo seleccionado. Las columnas
# "Valor Despues Retenciones" y "Referencia" se exportan EN BLANCO: las diligencia
# el usuario/el banco y, al re-subir el archivo, se guardan en el documento
# (`valor_despues_retenciones` y `Referencia_bancaria`; ver /importar-pago).
CABECERAS_ARCHIVO_PAGO = [
    "Consecutivo", "Tipo Identificacion", "Numero Identificacion", "Nombre Titular",
    "Numero Cuenta", "Tipo de Producto", "Codigo del Banco", "Valor Total", "Manifiesto",
    "Valor Despues Retenciones", "Referencia",
]


@router.post("/exportar-pago")
async def exportar_pago(req: ExportarPagoRequest):
    """Archivo plano bancario de los consecutivos seleccionados (FINANCIERO/ADMIN)."""
    import io
    from openpyxl import Workbook
    from openpyxl.styles import Alignment, Border, Font, PatternFill, Side

    info = _resolver_usuario(req.usuario)
    _requiere(info, {"FINANCIERO", "ADMIN"}, "exportar el archivo de pago")

    consecutivos = [c.strip() for c in req.consecutivos if c and c.strip()]
    if not consecutivos:
        raise HTTPException(status_code=422, detail="Seleccione al menos un consecutivo.")

    docs = list(col_activos.find({"consecutivo": {"$in": consecutivos}}))
    encontrados = {d.get("consecutivo") for d in docs}
    faltantes = [c for c in consecutivos if c not in encontrados]
    if faltantes:
        raise HTTPException(
            status_code=404,
            detail=f"No se encontraron en solicitudes activas: {', '.join(faltantes)}",
        )
    # Solo solicitudes listas para pagar (aprobadas + trámite Vulcano OK).
    no_pagables = [
        d["consecutivo"] for d in docs
        if d.get("estado") != "aprobado" or d.get("tramite_vulcano") != "ok"
    ]
    if no_pagables:
        raise HTTPException(
            status_code=422,
            detail=f"Solo se exportan solicitudes aprobadas con trámite Vulcano OK. "
                   f"Revisar: {', '.join(no_pagables)}",
        )

    wb = Workbook()
    ws = wb.active
    ws.title = "Pago"
    header_font = Font(bold=True, color="FFFFFF")
    header_fill = PatternFill(start_color="004d40", end_color="004d40", fill_type="solid")
    thin = Border(*(Side(style="thin"),) * 4)
    for i, c in enumerate(CABECERAS_ARCHIVO_PAGO, 1):
        cell = ws.cell(row=1, column=i, value=c)
        cell.font = header_font
        cell.fill = header_fill
        cell.border = thin
        cell.alignment = Alignment(horizontal="center")
    ws.column_dimensions["C"].number_format = "@"   # identificación como texto
    ws.column_dimensions["E"].number_format = "@"   # número de cuenta como texto
    ws.column_dimensions["I"].number_format = "@"   # manifiesto como texto
    ws.column_dimensions["K"].number_format = "@"   # referencia como texto

    # Abreviatura del tipo de producto para el formato bancario:
    # Ahorros → CA, Corriente → CC, Tarjeta prepago → TP. El resto (Depósito
    # electrónico, Billetera digital) no tiene abreviatura definida: sale tal cual.
    _TIPO_PRODUCTO_COD = {
        "AHORROS": "CA",
        "CORRIENTE": "CC",
        "TARJETA PREPAGO": "TP",
    }

    for r, d in enumerate(docs, start=2):
        db_ = d.get("datos_bancarios", {}) or {}
        tipo_prod_raw = (db_.get("tipo_cuenta") or "").strip().upper()
        # Código del banco: se guarda en la solicitud al crear/editar; si falta
        # (docs anteriores al fix), se resuelve en el momento desde el catálogo.
        codigo_banco = str(db_.get("codigo_banco") or "").strip()
        if not codigo_banco and db_.get("banco"):
            doc_banco = _buscar_banco_catalogo(db_.get("banco", ""))
            codigo_banco = str((doc_banco or {}).get("codigo", "") or "")
        fila = [
            d.get("consecutivo", ""),                                 # Consecutivo
            (db_.get("tipo_id_titular") or "").strip().upper() or "CC",  # CC o NIT
            str(db_.get("cedula_titular") or ""),                     # Número identificación
            db_.get("nombre_titular", ""),                            # Nombre titular
            str(db_.get("numero_cuenta") or ""),                      # Número cuenta
            _TIPO_PRODUCTO_COD.get(tipo_prod_raw, tipo_prod_raw),    # Tipo de producto (CA/CC/TP)
            codigo_banco,                                             # Código del banco
            _a_numero(d.get("valor_total")),                         # Valor total del consecutivo
            str(d.get("manifiesto") or ""),                           # Manifiesto
            "",                                                       # Valor después de retenciones (lo diligencia el usuario)
            "",                                                       # Referencia (la llena el banco)
        ]
        for i, v in enumerate(fila, 1):
            ws.cell(row=r, column=i, value=v).border = thin

    output = io.BytesIO()
    wb.save(output)
    output.seek(0)
    return Response(
        content=output.read(),
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f"attachment; filename=pago_otros_costos_{_hoy_colombia().strftime('%Y%m%d')}.xlsx"},
    )


def _celda_texto(v) -> str:
    """Celda Excel → texto limpio (cero decimal de openpyxl: 1.23e+08 → '123000000')."""
    if v is None:
        return ""
    if isinstance(v, float) and v.is_integer():
        return str(int(v))
    return str(v).strip()


@router.post("/importar-pago")
async def importar_pago(
    usuario: str = Query(...),
    archivo: UploadFile = File(...),
    request: Request = None,
):
    """Sube el archivo plano bancario (el mismo que se descargó, con las columnas
    Valor Despues Retenciones y Referencia ya diligenciadas) y:

      1. Registra el pago de cada consecutivo (estado pagado + pago.referencia =
         Referencia_bancaria + valor_despues_retenciones), y
      2. Mueve las solicitudes al histórico (historico_otros_costos).

    El Financiero puede también dejar la referencia o el valor vacíos: en ese
    caso la solicitud se marca pagada sin referencia / sin valor (igual que el
    registro manual).
    FINANCIERO/ADMIN únicamente. Columnas requeridas: Consecutivo y Referencia."""
    import io
    from openpyxl import load_workbook

    info = _resolver_usuario(usuario)
    _requiere(info, {"FINANCIERO", "ADMIN"}, "importar el archivo de pago")

    contenido = await archivo.read()
    if not contenido:
        raise HTTPException(status_code=422, detail="El archivo está vacío.")
    try:
        wb = load_workbook(io.BytesIO(contenido), data_only=True, read_only=True)
    except Exception:
        raise HTTPException(status_code=422, detail="El archivo no es un Excel válido (.xlsx).")
    ws = wb.active

    filas = list(ws.iter_rows(values_only=True))
    wb.close()
    if not filas:
        raise HTTPException(status_code=422, detail="El archivo no tiene filas.")

    # Localizar las columnas por cabecera (tolerante a mayúsculas/acentos/espacios).
    def _norm_col(s) -> str:
        return re.sub(r"\s+", " ", str(s or "").strip().lower())

    cabeceras = {_norm_col(c): i for i, c in enumerate(filas[0]) if c is not None}
    col_consec = next((cabeceras[k] for k in cabeceras
                       if k in ("consecutivo", "consecutivo oc")), None)
    col_ref = next((cabeceras[k] for k in cabeceras
                    if "referencia" in k and not k.startswith("referencia pago")), None)
    col_vdr = next((cabeceras[k] for k in cabeceras
                    if "despues de retenciones" in k or "despues retenciones" in k), None)
    if col_consec is None or col_ref is None:
        raise HTTPException(
            status_code=422,
            detail="El archivo debe tener las columnas 'Consecutivo' y 'Referencia'.",
        )

    resultados, errores = [], []
    ahora = _ahora_utc()
    for fila in filas[1:]:
        if fila is None or all(v is None or str(v).strip() == "" for v in fila):
            continue
        consecutivo = _celda_texto(fila[col_consec] if col_consec < len(fila) else "")
        referencia = _celda_texto(fila[col_ref] if col_ref < len(fila) else "")
        vdr_crudo = _celda_texto(fila[col_vdr] if (col_vdr is not None and col_vdr < len(fila)) else "")
        try:
            valor_despues_retenciones = float(vdr_crudo.replace("$", "").replace(",", "").replace(" ", "")) if vdr_crudo else None
        except ValueError:
            valor_despues_retenciones = None
        if not consecutivo:
            continue
        doc = col_activos.find_one({"consecutivo": consecutivo})
        if not doc:
            # ¿Ya está pagada en el histórico? → idempotente, no es error.
            if col_historico.find_one({"consecutivo": consecutivo}, {"_id": 1}):
                resultados.append({"consecutivo": consecutivo, "estado": "ya_pagada"})
                continue
            errores.append({"consecutivo": consecutivo, "detalle": "No encontrada en activos"})
            continue
        if doc.get("estado") != "aprobado":
            errores.append({"consecutivo": consecutivo,
                            "detalle": f"Estado {doc.get('estado')} (debe estar aprobada)"})
            continue
        if doc.get("tramite_vulcano") != "ok":
            errores.append({"consecutivo": consecutivo, "detalle": "Trámite Vulcano pendiente"})
            continue

        pago = {
            "usuario": info["usuario"], "nombre": info["nombre"], "rol": info["perfil"],
            "estado_pago": "PAGADO",
            "fecha_pago": ahora,
            "fecha_pago_ingresada": None,
            "referencia": referencia,
            "valor_despues_retenciones": valor_despues_retenciones,
            "observaciones": "Pago registrado por archivo plano bancario",
        }
        mov_pago = _nuevo_movimiento("registro_pago", "aprobado", "pagado", info,
                                     f"Archivo bancario. Referencia: {referencia or '(sin referencia)'}",
                                     _ip(request))
        # Guardar atómicamente SOLO si sigue aprobada + trámite OK (anti-doble-pago).
        set_pago = {"estado": "pagado", "pago": pago, "Referencia_bancaria": referencia,
                    "updated_at": ahora}
        if valor_despues_retenciones is not None:
            set_pago["valor_despues_retenciones"] = valor_despues_retenciones
        res = col_activos.update_one(
            {"consecutivo": consecutivo, "estado": "aprobado", "tramite_vulcano": "ok"},
            {"$set": set_pago,
             "$push": {"historial_movimientos": mov_pago}},
        )
        if res.matched_count == 0:
            errores.append({"consecutivo": consecutivo, "detalle": "Cambio de estado simultáneo"})
            continue

        doc_final = col_activos.find_one({"consecutivo": consecutivo})
        if doc_final:
            await asyncio.to_thread(_notificar_pago, doc_final)
            await asyncio.to_thread(_notificar_pago_conductor, doc_final)
        mov_hist = _nuevo_movimiento("paso_historico", "pagado", "pagado", info,
                                     "Paso al histórico (archivo bancario)", _ip(request))
        col_activos.update_one({"consecutivo": consecutivo},
                               {"$push": {"historial_movimientos": mov_hist}})
        doc_final = col_activos.find_one({"consecutivo": consecutivo})
        _mover_documento(doc_final, col_historico)
        resultados.append({"consecutivo": consecutivo, "estado": "pagado",
                           "referencia_bancaria": referencia or "(sin referencia)",
                           "valor_despues_retenciones": valor_despues_retenciones})

    return {
        "mensaje": f"{len(resultados)} procesadas, {len(errores)} con error",
        "procesadas": resultados,
        "errores": errores,
    }


@router.post("/devolver-del-historico")
async def devolver_del_historico(req: DevolverDelHistoricoRequest, request: Request):
    """ADMIN/FINANCIERO: devuelve una solicitud PAGADA del histórico al operativo.
    La solicitud vuelve a `otros_costos` en estado 'devuelto' (su bandeja), con
    trámite Vulcano reseteado, conservando TODO el historial y agregando un
    movimiento de trazabilidad del regreso."""
    info = _resolver_usuario(req.usuario)
    _requiere(info, {"ADMIN", "FINANCIERO"}, "devolver solicitudes del histórico")
    if not (req.motivo or "").strip():
        raise HTTPException(status_code=422, detail="El motivo de devolución es obligatorio.")

    doc = col_historico.find_one({"consecutivo": req.consecutivo})
    if not doc:
        raise HTTPException(status_code=404, detail="Solicitud no encontrada en el histórico.")
    if doc.get("estado") != "pagado":
        raise HTTPException(status_code=422, detail="Solo se pueden devolver solicitudes pagadas del histórico.")

    ahora = _ahora_utc()
    mov = _nuevo_movimiento(
        "devolucion_historico", "pagado", "devuelto", info, req.motivo, _ip(request),
    )
    # Estado devuelto → vuelve a la bandeja del operativo; se resetea el trámite
    # Vulcano (al reaprobar, /aprobar también lo resetea) y la info del pago
    # previo queda en historial (trazabilidad), no en el doc activo.
    col_historico.update_one(
        {"consecutivo": req.consecutivo, "estado": "pagado"},
        {
            "$set": {
                "estado": "devuelto",
                "tramite_vulcano": "pendiente",
                "devuelta_del_historico": {
                    "usuario": info["usuario"], "nombre": info["nombre"],
                    "rol": info["perfil"], "fecha": ahora, "motivo": req.motivo,
                },
                "updated_at": ahora,
            },
            "$unset": {"pago": ""},   # el pago anterior ya quedó trazado en historial_movimientos
            "$push": {"historial_movimientos": mov},
        },
    )
    doc_devuelto = col_historico.find_one({"consecutivo": req.consecutivo})
    _mover_documento(doc_devuelto, col_activos, col_origen=col_historico)  # histórico → activos
    # Avisar al creador que su solicitud volvió para corrección (fire-and-forget).
    doc_notificar = col_activos.find_one({"consecutivo": req.consecutivo})
    if doc_notificar:
        await asyncio.to_thread(_notificar_devolucion, doc_notificar, req.motivo)
    return {
        "mensaje": "Solicitud devuelta al operativo desde el histórico",
        "consecutivo": req.consecutivo,
        "estado": "devuelto",
    }
