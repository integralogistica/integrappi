"""
Módulo «FMC Pacientes» — tabla de pacientes de Fresenius Medical Care +
programación de próximas fechas de entrega, en el schema ``fmc`` de PostgreSQL
(bd/bd_fmc.py). Herramienta nueva (2026-12): no reusa la colección Mongo
``pacientes_medical_care`` del cruce V3 (ese mundo queda intacto).

Contrato con el cliente:
  - Pacientes: CRUD + carga Excel editable por el equipo Integra Y por el
    cliente (perfil CLIENTE_FMC), cédula como llave (inmutable en edición).
  - Programación de entregas (~3 meses vista, con historial): SOLO el equipo
    Integra la edita; el cliente consulta.
  - Trazabilidad: TODA escritura queda en ``fmc.auditoría`` (quién, cuándo,
    diff campo a campo, snapshot de lo borrado, resumen de cargas masivas).
    El visor de auditoría es interno (CLIENTE_FMC no lo ve).

Permisos (patrón cuentas_placa): identidad SIEMPRE del JWT validado por la
dependencia del router (_actor_desde_token → ContextVar de otros_costos); el
parámetro `usuario` del frontend se ignora.
"""

import io
import logging
import re
import unicodedata
from datetime import date, datetime, timedelta
from typing import Optional

import psycopg2.extras

from fastapi import APIRouter, Depends, File, Form, HTTPException, Query, UploadFile
from fastapi.responses import Response
from openpyxl import Workbook, load_workbook
from openpyxl.styles import Font, PatternFill
from psycopg2.extras import RealDictCursor, execute_values
from pydantic import BaseModel

from bd.bd_fmc import (
    _asegurar_schema_fmc,
    _autoasignar_fecha_ruta,
    _autoasignar_lote,
    _conexion,
    _diff_campos,
    _registrar_auditoria,
)
from rutas.otros_costos import _actor_desde_token, _hoy_colombia, _requiere, _resolver_usuario

logger = logging.getLogger(__name__)

router = APIRouter(
    prefix="/fmc/pacientes",
    tags=["FMC Pacientes"],
    dependencies=[Depends(_actor_desde_token)],
)

# Lectura/escritura de pacientes: equipo Integra + cliente FMC.
PERFILES_FMC = {"ADMIN", "OPERATIVO", "CONTROL", "COORDINADOR", "ANALISTA", "CLIENTE_FMC"}
# Programación de entregas y visor de auditoría: SOLO equipo Integra.
PERFILES_PROG = PERFILES_FMC - {"CLIENTE_FMC"}

# (2026-12-14, tarde) La zona NO vive en el paciente: departamento/municipio/
# población/ruta/CEDI se consultan del catálogo fmc.divipolas por la llave
# `divipola` (LEFT JOIN). El paciente trae solo sus datos propios.
CAMPOS_PACIENTE = ["sede", "nombre", "direccion", "divipola", "celular"]
ESTADOS_PROG = {"PROGRAMADA", "REPROGRAMADA", "ENTREGADA", "CANCELADA"}
MEDIA_TYPE_XLSX = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
CABECERAS_PACIENTES = ["SEDE", "NOMBRE", "CEDULA", "DIRECCION", "DIVIPOLA", "CELULAR", "ESTADO"]
CABECERAS_PROGRAMACION = ["CEDULA", "FECHA ENTREGA (DD/MM/AAAA)", "NOTA"]

# Cédula colombiana: 5-15 dígitos (mismo criterio de cuentas_placa).
REGEX_CEDULA = re.compile(r"\d{5,15}")


# ── Helpers ───────────────────────────────────────────────────────────────────
def _sin_acentos(s) -> str:
    return unicodedata.normalize("NFKD", str(s or "")).encode("ascii", "ignore").decode()


# Placeholders que significan «no hay dato» (típicos de exportaciones Excel).
_PLACEHOLDERS_VACIOS = {"", "N/A", "N.A.", "NA", "-", "--", "NULL", "NINGUNO", "?"}


def _limpiar_texto(v) -> str:
    """(2026-12-14, noche) Texto SANEADO para guardar — nada de basura vacía:
    - Espacios de más FUERA y DENTRO (dobles, tabs, saltos) colapsados a uno.
    - El espacio invisible \\xa0 de Excel se vuelve espacio normal.
    - Placeholders sin dato («N/A», «-», «NULL»...) quedan como cadena VACÍA.
    La cédula/divipola no pasan por acá: ellas tienen su limpieza de dígitos."""
    if v is None:
        return ""
    s = unicodedata.normalize("NFKC", str(v)).replace("\xa0", " ")
    s = re.sub(r"\s+", " ", s).strip()
    return "" if s.upper() in _PLACEHOLDERS_VACIOS else s


def _norm_col(s) -> str:
    """Cabecera Excel → clave normalizada (sin acentos, lower, espacios colapsados)."""
    return re.sub(r"\s+", " ", _sin_acentos(s).strip().lower())


def _celda_texto(v) -> str:
    """Celda Excel → texto limpio (cero decimal de openpyxl: 1.23e+08 → '123000000')."""
    if v is None:
        return ""
    if isinstance(v, float) and v.is_integer():
        return str(int(v))
    return str(v).strip()


def _validar_cedula(valor: str) -> str:
    """Cédula normalizada (solo dígitos) o lanza 422."""
    v = re.sub(r"\D", "", str(valor or ""))
    if not REGEX_CEDULA.fullmatch(v):
        raise HTTPException(
            status_code=422,
            detail=f"Cédula '{valor}' inválida: debe tener entre 5 y 15 dígitos.",
        )
    return v


def _parsear_fecha(valor, campo: str = "La fecha") -> date:
    """Acepta datetime/date de Excel, YYYY-MM-DD, DD/MM/YYYY o DD-MM-YYYY."""
    if isinstance(valor, datetime):
        return valor.date()
    if isinstance(valor, date):
        return valor
    s = str(valor or "").strip()
    for fmt in ("%Y-%m-%d", "%d/%m/%Y", "%d-%m-%Y"):
        try:
            return datetime.strptime(s[:10], fmt).date()
        except ValueError:
            continue
    raise HTTPException(
        status_code=422,
        detail=f"{campo} '{valor}' inválida. Use DD/MM/AAAA o AAAA-MM-DD.",
    )


def _fecha_o_hoy(valor: Optional[str]) -> date:
    return _parsear_fecha(valor) if valor else _hoy_colombia()


def _serializar_paciente(fila: dict) -> dict:
    out = dict(fila)
    for k in ("creado_en", "actualizado_en"):
        v = out.get(k)
        out[k] = v.isoformat() if hasattr(v, "isoformat") else v
    prox = out.get("proximas")
    if isinstance(prox, list):
        out["proximas"] = [d.isoformat() if hasattr(d, "isoformat") else d for d in prox]
    return out


def _serializar_prog(fila: dict) -> dict:
    out = dict(fila)
    for k in ("fecha_entrega", "creado_en", "actualizado_en"):
        v = out.get(k)
        out[k] = v.isoformat() if hasattr(v, "isoformat") else v
    return out


def _obtener_paciente(cur, cedula: str, incluir_inactivos: bool = False) -> Optional[dict]:
    cond = "" if incluir_inactivos else " AND activo"
    cur.execute(f"SELECT * FROM fmc.pacientes WHERE cedula = %s{cond};", [cedula])
    return cur.fetchone()


class PacienteRequest(BaseModel):
    usuario: str = ""   # legacy tests; en producción se ignora (actor del JWT)
    cedula: str
    nombre: str = ""    # opcional: la cédula es la única garantía
    sede: str = ""
    direccion: str = ""
    divipola: str = ""
    celular: str = ""


class ProgramacionRequest(BaseModel):
    usuario: str = ""   # legacy tests; en producción se ignora (actor del JWT)
    cedula: str
    fecha_entrega: str
    nota: str = ""
    estado: str = "PROGRAMADA"


class ProgramacionEditarRequest(BaseModel):
    fecha_entrega: Optional[str] = None
    estado: Optional[str] = None
    nota: Optional[str] = None


# ── Listado y detalle ─────────────────────────────────────────────────────────
_SQL_PROXIMAS = """
    COALESCE((
        SELECT json_agg(e.fecha_entrega ORDER BY e.fecha_entrega)
        FROM fmc.programacion_entregas e
        WHERE e.cedula = p.cedula
          AND e.fecha_entrega >= CURRENT_DATE
          AND e.fecha_entrega <= CURRENT_DATE + INTERVAL '3 months'
          AND e.estado <> 'CANCELADA'
    ), '[]'::json) AS proximas
"""

# Zona del paciente SIEMPRE desde el catálogo (LEFT JOIN por la llave divipola):
# el JOIN va con alias `p` para el paciente y `z` para la divipola.
_SQL_ZONA = """
    LEFT JOIN fmc.divipolas z ON z.divipola = p.divipola
"""


def _requerir_divipola_en_catalogo(cur, divipola_cruda) -> dict:
    """Valida la divipola del paciente y EXIGE que exista en el catálogo: la
    creación/actualización de divipolas la hace el equipo Integra en el catálogo
    (nada nace automáticamente). 422 con instrucción si no existe. Devuelve la
    fila del catálogo (para adjuntar la zona a la respuesta)."""
    div = _validar_divipola(divipola_cruda)  # 422 si es vacía/malformada
    cur.execute("SELECT * FROM fmc.divipolas WHERE divipola = %s;", [div])
    zona = cur.fetchone()
    if not zona:
        raise HTTPException(
            status_code=422,
            detail=f"La divipola {div} no existe en el catálogo. El equipo Integra debe crearla "
                   f"primero (módulo Divipolas) y volver a intentar.",
        )
    return dict(zona)


@router.get("/")
async def listar(
    usuario: str = Query(""),
    q: str = Query("", description="Busca por cédula o nombre (contiene)"),
    sede: str = Query(""),
    cedi: str = Query(""),
    ruta: str = Query(""),
    activo: Optional[bool] = Query(True),
    skip: int = Query(0, ge=0),
    limit: int = Query(50, ge=1, le=200),
):
    """Pacientes paginados con la columna `proximas` (fechas de entrega
    futuras ≤ 3 meses, ordenadas) — la vista que espera el cliente."""
    _asegurar_schema_fmc()
    info = _resolver_usuario(usuario)
    _requiere(info, PERFILES_FMC, "ver la tabla de pacientes FMC")

    condiciones, params = [], []
    if activo is not None:
        condiciones.append("p.activo = %s")
        params.append(activo)
    if q.strip():
        condiciones.append("(p.cedula ILIKE %s OR p.nombre ILIKE %s OR z.municipio ILIKE %s)")
        patron = f"%{q.strip()}%"
        params += [patron, patron, patron]
    if sede.strip():
        condiciones.append("p.sede ILIKE %s")
        params.append(f"%{sede.strip()}%")
    # CEDI y ruta viven en el catálogo: filtran por la zona del paciente.
    if cedi.strip():
        condiciones.append("z.cedi ILIKE %s")
        params.append(f"%{cedi.strip()}%")
    if ruta.strip():
        condiciones.append("z.ruta ILIKE %s")
        params.append(f"%{ruta.strip()}%")
    where = f"WHERE {' AND '.join(condiciones)}" if condiciones else ""

    try:
        with _conexion() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    f"SELECT COUNT(*) AS n FROM fmc.pacientes p {_SQL_ZONA} {where}", params)
                total = cur.fetchone()["n"]
                cur.execute(
                    f"""
                    SELECT p.*,
                           NULLIF(z.municipio, '') AS municipio,
                           NULLIF(z.departamento, '') AS departamento,
                           NULLIF(z.poblacion, '') AS poblacion,
                           NULLIF(z.ruta, '') AS ruta,
                           NULLIF(z.cedi, '') AS cedi,
                           {_SQL_PROXIMAS}
                    FROM fmc.pacientes p {_SQL_ZONA} {where}
                    ORDER BY p.nombre, p.cedula
                    LIMIT %s OFFSET %s;
                    """,
                    params + [limit, skip],
                )
                items = [_serializar_paciente(f) for f in cur.fetchall()]
        return {"total": total, "skip": skip, "limit": limit, "items": items}
    except HTTPException:
        raise
    except Exception:
        logger.exception("[FMC] Error listando pacientes")
        raise HTTPException(status_code=503, detail="Error consultando la tabla de pacientes.")


# ── CRUD pacientes ────────────────────────────────────────────────────────────
@router.post("/crear")
async def crear(req: PacienteRequest):
    _asegurar_schema_fmc()
    info = _resolver_usuario(req.usuario)
    _requiere(info, PERFILES_FMC, "crear pacientes FMC")

    cedula = _validar_cedula(req.cedula)
    # (2026-12-14, tarde) El NOMBRE es OPCIONAL: lo único que nunca falta es la
    # CÉDULA (llave). Se guarda en mayúsculas cuando llega.
    nombre = _limpiar_texto(req.nombre).upper()

    try:
        with _conexion() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                existente = _obtener_paciente(cur, cedula, incluir_inactivos=True)
                if existente:
                    detalle = (
                        "Ya existe un paciente activo con esa cédula."
                        if existente["activo"]
                        else "Ya existe un paciente con esa cédula pero está ELIMINADO: "
                             "reactívelo desde la tabla (filtro «incluir eliminados») o consúltelo con Integra."
                    )
                    raise HTTPException(status_code=409, detail=detalle)
                valores = {c: _limpiar_texto(getattr(req, c)) for c in CAMPOS_PACIENTE}
                zona = _requerir_divipola_en_catalogo(cur, valores["divipola"])
                valores["divipola"] = zona["divipola"]   # guardar NORMALIZADA (solo dígitos)
                cur.execute(
                    """
                    INSERT INTO fmc.pacientes
                        (cedula, sede, nombre, direccion, divipola, celular, creado_por, actualizado_por)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s) RETURNING *;
                    """,
                    [cedula] + [valores[c] for c in CAMPOS_PACIENTE]
                    + [info["usuario"], info["usuario"]],
                )
                fila = dict(cur.fetchone())
                _registrar_auditoria(cur, "creacion", "paciente", cedula, info,
                                     {"snapshot": _serializar_paciente(fila)})
                # (2026-12-16) Al nacer, entra a su RUTA: día con MENOS pacientes
                # (si la ruta se sirve varios días del mes, típicos urbanos). Si
                # la ruta aún no tiene días, no se inventa nada (None).
                fecha_auto = _autoasignar_fecha_ruta(cur, cedula, valores["divipola"], info)
        return {"mensaje": "Paciente creado",
                "fecha_autoasignada": fecha_auto.isoformat() if fecha_auto else None,
                "paciente": {**_serializar_paciente(fila),
                             "municipio": zona.get("municipio"), "departamento": zona.get("departamento"),
                             "poblacion": zona.get("poblacion"), "ruta": zona.get("ruta"),
                             "cedi": zona.get("cedi")}}
    except HTTPException:
        raise
    except Exception:
        logger.exception("[FMC] Error creando paciente %s", cedula)
        raise HTTPException(status_code=503, detail="Error creando el paciente.")


@router.put("/editar")
async def editar(req: PacienteRequest, cedula: str = Query(..., description="Cédula del paciente a editar (inmutable)")):
    """Edita los campos del paciente. La cédula NO es editable (es la llave de
    la programación y de la auditoría): para corregirla, eliminar y crear."""
    _asegurar_schema_fmc()
    info = _resolver_usuario(req.usuario)
    _requiere(info, PERFILES_FMC, "editar pacientes FMC")

    cedula = _validar_cedula(cedula)
    if (req.cedula or "").strip() and re.sub(r"\D", "", req.cedula) != cedula:
        raise HTTPException(
            status_code=422,
            detail="La cédula no es editable (es la llave del paciente). Elimine y cree de nuevo si debe corregirla.",
        )
    nombre = _limpiar_texto(req.nombre).upper()   # opcional: la llave es la cédula

    try:
        with _conexion() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                actual = _obtener_paciente(cur, cedula, incluir_inactivos=True)
                if not actual:
                    raise HTTPException(status_code=404, detail="Paciente no encontrado.")
                nuevo = {c: _limpiar_texto(getattr(req, c)) for c in CAMPOS_PACIENTE}
                zona = _requerir_divipola_en_catalogo(cur, nuevo["divipola"])
                nuevo["divipola"] = zona["divipola"]   # guardar NORMALIZADA (solo dígitos)
                cambios = _diff_campos(
                    {c: actual.get(c, "") for c in CAMPOS_PACIENTE}, nuevo
                )
                if not cambios:
                    return {"mensaje": "Sin cambios por aplicar", "paciente": _serializar_paciente(actual)}
                sets = ", ".join(f"{c} = %s" for c in nuevo)
                cur.execute(
                    f"""
                    UPDATE fmc.pacientes SET {sets},
                        actualizado_por = %s, actualizado_en = now()
                    WHERE cedula = %s RETURNING *;
                    """,
                    list(nuevo.values()) + [info["usuario"], cedula],
                )
                fila = dict(cur.fetchone())
                _registrar_auditoria(cur, "edicion", "paciente", cedula, info,
                                     {"campos": cambios})
        return {"mensaje": "Paciente actualizado",
                "paciente": {**_serializar_paciente(fila),
                             "municipio": zona.get("municipio"), "departamento": zona.get("departamento"),
                             "poblacion": zona.get("poblacion"), "ruta": zona.get("ruta"),
                             "cedi": zona.get("cedi")}}
    except HTTPException:
        raise
    except Exception:
        logger.exception("[FMC] Error editando paciente %s", cedula)
        raise HTTPException(status_code=503, detail="Error actualizando el paciente.")


@router.delete("/eliminar")
async def eliminar(cedula: str = Query(...), usuario: str = Query("")):
    """Borrado LÓGICO (activo=FALSE): el historial de programación y auditoría
    del paciente se conserva. Se ve con el filtro activo=false."""
    _asegurar_schema_fmc()
    info = _resolver_usuario(usuario)
    _requiere(info, PERFILES_FMC, "eliminar pacientes FMC")

    cedula = _validar_cedula(cedula)
    try:
        with _conexion() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                actual = _obtener_paciente(cur, cedula)
                if not actual:
                    raise HTTPException(status_code=404, detail="Paciente no encontrado (o ya eliminado).")
                cur.execute(
                    """
                    UPDATE fmc.pacientes
                    SET activo = FALSE, actualizado_por = %s, actualizado_en = now()
                    WHERE cedula = %s RETURNING *;
                    """,
                    [info["usuario"], cedula],
                )
                fila = dict(cur.fetchone())
                _registrar_auditoria(cur, "eliminacion", "paciente", cedula, info,
                                     {"snapshot": _serializar_paciente(fila)})
        return {"mensaje": f"Paciente {fila['nombre']} eliminado (borrado lógico)"}
    except HTTPException:
        raise
    except Exception:
        logger.exception("[FMC] Error eliminando paciente %s", cedula)
        raise HTTPException(status_code=503, detail="Error eliminando el paciente.")


@router.post("/reactivar")
async def reactivar(cedula: str = Query(...), usuario: str = Query("")):
    """Reactiva un paciente borrado lógicamente (conserva su programación)."""
    _asegurar_schema_fmc()
    info = _resolver_usuario(usuario)
    _requiere(info, PERFILES_FMC, "reactivar pacientes FMC")

    cedula = _validar_cedula(cedula)
    try:
        with _conexion() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                actual = _obtener_paciente(cur, cedula, incluir_inactivos=True)
                if not actual:
                    raise HTTPException(status_code=404, detail="Paciente no encontrado.")
                if actual["activo"]:
                    return {"mensaje": "El paciente ya está activo"}
                cur.execute(
                    """
                    UPDATE fmc.pacientes
                    SET activo = TRUE, actualizado_por = %s, actualizado_en = now()
                    WHERE cedula = %s RETURNING *;
                    """,
                    [info["usuario"], cedula],
                )
                fila = dict(cur.fetchone())
                _registrar_auditoria(cur, "edicion", "paciente", cedula, info,
                                     {"campos": [{"campo": "activo", "valor_anterior": False, "valor_nuevo": True}]})
        return {"mensaje": "Paciente reactivado", "paciente": _serializar_paciente(fila)}
    except HTTPException:
        raise
    except Exception:
        logger.exception("[FMC] Error reactivando paciente %s", cedula)
        raise HTTPException(status_code=503, detail="Error reactivando el paciente.")


# ── Carga masiva pacientes (Excel, upsert por cédula) ─────────────────────────
_ALIASES_COLUMNAS = {
    "sede": ("sede",),
    "nombre": ("nombre", "paciente", "nombre paciente"),
    "cedula": ("cedula",),
    "direccion": ("direccion", "direccion paciente"),
    "divipola": ("divipola",),
    "departamento": ("departamento", "dpto", "depto"),
    "municipio": ("municipio", "ciudad"),
    "poblacion": ("poblacion",),
    "ruta": ("ruta",),
    "cedi": ("cedi",),
    "celular": ("celular", "telefono", "cel"),
    # ESTADO no es campo del paciente (va a la columna `activo`), pero el
    # localizador necesita encontrarla para leer VIGENTE/INACTIVO del archivo.
    "estado": ("estado", "vigente", "activo", "status"),
}


def _localizar_columnas(filas) -> dict:
    cabeceras = {_norm_col(c): i for i, c in enumerate(filas[0]) if c is not None}
    columnas = {}
    for campo, alias in _ALIASES_COLUMNAS.items():
        idx = next((cabeceras[a] for a in alias if a in cabeceras), None)
        if idx is not None:
            columnas[campo] = idx
    return columnas


@router.post("/importar-excel")
async def importar_excel(archivo: UploadFile = File(...), usuario: str = Query("")):
    """Carga/actualiza pacientes desde Excel (upsert por cédula). Valida fila a
    fila sin abortar el resto; la cédula duplicada DENTRO del archivo se reporta
    como error de fila (determinístico: gana la primera ocurrencia)."""
    _asegurar_schema_fmc()
    info = _resolver_usuario(usuario)
    _requiere(info, PERFILES_FMC, "importar pacientes FMC")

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

    columnas = _localizar_columnas(filas)
    faltan = [c for c in ("nombre", "cedula") if c not in columnas]
    if faltan:
        raise HTTPException(
            status_code=422,
            detail=f"El archivo debe tener al menos las columnas NOMBRE y CEDULA (faltan: {', '.join(faltan).upper()}). "
                   f"Use la plantilla descargable.",
        )

    # (2026-12-14, noche) Columna ESTADO opcional: cada paciente sube VIGENTE o
    # INACTIVO según el archivo (tras el borrón de la tabla, el estado viene en
    # el plano). Sin la columna → los nuevos nacen vigentes y los existentes
    # NO se tocan (ni se re-activan).
    idx_estado = columnas.get("estado") or columnas.get("vigente") or columnas.get("activo") or columnas.get("status")
    ESTADOS_INACTIVOS = {"INACTIVO", "INACTIVA", "RETIRADO", "RETIRADA", "NO", "F", "FALSE", "0", "INHABILITADO"}

    def celda(fila, campo):
        idx = columnas.get(campo)
        return _celda_texto(fila[idx]) if idx is not None and idx < len(fila) else ""

    # ── Fase 1: validar TODO en memoria (sin tocar la BD) ──────────────────────
    resultados, errores, vistos, validas = [], [], set(), []
    for n, fila in enumerate(filas[1:], start=2):
        if fila is None or all(v is None or str(v).strip() == "" for v in fila):
            continue
        try:
            cedula = _validar_cedula(celda(fila, "cedula"))
            if cedula in vistos:
                raise HTTPException(422, detail=f"La cédula {cedula} aparece repetida en el archivo.")
            nombre = _limpiar_texto(celda(fila, "nombre")).upper()   # opcional
            nuevo = {c: _limpiar_texto(celda(fila, c)) for c in CAMPOS_PACIENTE}
            # La divipola es OBLIGATORIA y debe existir en el catálogo (la
            # creación de divipolas la hace solo el equipo Integra). Se guarda
            # NORMALIZADA (solo dígitos) para que el JOIN de zona siempre matchee.
            nuevo["divipola"] = _validar_divipola(nuevo["divipola"])
            activo_archivo = None
            if idx_estado is not None:
                valor = _celda_texto(fila[idx_estado] if idx_estado < len(fila) else "").strip().upper()
                activo_archivo = valor not in ESTADOS_INACTIVOS   # vacío → VIGENTE
        except HTTPException as e:
            errores.append({"fila": n, "cedula": celda(fila, "cedula"), "detalle": str(e.detail)})
            continue
        vistos.add(cedula)
        validas.append((n, cedula, nuevo, activo_archivo))

    # (2026-12-14, noche) TODO-O-NADA también para errores de FILA (cédula
    # inválida, repetida en el archivo, etc.): el usuario decidió que si hay
    # UNA fila mala no se carga NADA — se lista para corregir y re-subir.
    if errores:
        raise HTTPException(
            status_code=422,
            detail={
                "mensaje": f"El archivo tiene {len(errores)} fila{'s' if len(errores) != 1 else ''} con error "
                           f"de {len(validas) + len(errores)} filas de datos. NADA fue cargado: "
                           f"corrija las filas y vuelva a subir el archivo.",
                "errores": errores[:500],
                "total_errores": len(errores),
            },
        )

    # ── Fase 2: BD en BATCH ────────────────────────────────────────────────────
    # (2026-12-14, performance) El PG vive en Render (~150-300 ms por sentencia):
    # el bucle fila-a-fila hacía 3 roundtrips POR FILA (SELECT+upsert+auditoría)
    # y mil registros tardaban ~10 min. Ahora: 1 SELECT masivo + INSERT/UPDATE
    # con execute_values + UN solo evento de auditoría con los diffs.
    if validas:
        try:
            with _conexion() as conn:
                with conn.cursor(cursor_factory=RealDictCursor) as cur:
                    # TODO-O-NADA: las divipolas del archivo deben EXISTIR en el
                    # catálogo. Si falta alguna, NO se sube nada: se devuelve la
                    # lista (sin repetir) para que Integra las cree primero.
                    divs_archivo = sorted({nuevo["divipola"] for _, _, nuevo, _ in validas})
                    cur.execute(
                        "SELECT divipola FROM fmc.divipolas WHERE divipola = ANY(%s);",
                        [divs_archivo],
                    )
                    en_catalogo = {f["divipola"] for f in cur.fetchall()}
                    faltantes = [d for d in divs_archivo if d not in en_catalogo]
                    if faltantes:
                        raise HTTPException(
                            status_code=422,
                            detail={
                                "mensaje": f"Antes de subir la información, el equipo Integra debe crear "
                                           f"{len(faltantes)} divipola{'s' if len(faltantes) != 1 else ''} "
                                           f"en el catálogo (módulo Divipolas) y volver a subir el archivo. "
                                           f"NADA fue cargado.",
                                "divipolas_faltantes": faltantes,
                                "cantidad": len(faltantes),
                            },
                        )

                    cur.execute(
                        "SELECT * FROM fmc.pacientes WHERE cedula = ANY(%s);",
                        [[ced for _, ced, _, _ in validas]],
                    )
                    actuales = {f["cedula"]: dict(f) for f in cur.fetchall()}

                    a_insertar, a_actualizar, cambios_audit = [], [], []
                    for n, cedula, nuevo, activo_archivo in validas:
                        actual = actuales.get(cedula)
                        if actual is None:
                            a_insertar.append(
                                tuple([cedula] + [nuevo[c] for c in CAMPOS_PACIENTE]
                                      + [(activo_archivo if activo_archivo is not None else True)]
                                      + [info["usuario"], info["usuario"]])
                            )
                            resultados.append({"fila": n, "cedula": cedula, "accion": "creado"})
                        else:
                            cambios = _diff_campos({c: actual.get(c, "") or "" for c in CAMPOS_PACIENTE}, nuevo)
                            cambio_estado = activo_archivo is not None and bool(actual["activo"]) != activo_archivo
                            if cambio_estado:
                                cambios.append({"campo": "estado",
                                                "valor_anterior": "VIGENTE" if actual["activo"] else "INACTIVO",
                                                "valor_nuevo": "VIGENTE" if activo_archivo else "INACTIVO"})
                            if cambios:
                                a_actualizar.append(
                                    tuple([cedula] + [nuevo[c] for c in CAMPOS_PACIENTE]
                                          + [(activo_archivo if activo_archivo is not None else bool(actual["activo"]))]
                                          + [info["usuario"]])
                                )
                                cambios_audit.append({"fila_n": n, "cedula": cedula, "campos": cambios})
                                resultados.append({"fila": n, "cedula": cedula, "accion": "actualizado"})
                            else:
                                resultados.append({"fila": n, "cedula": cedula, "accion": "sin_cambios"})

                    if a_insertar:
                        execute_values(
                            cur,
                            """
                            INSERT INTO fmc.pacientes
                                (cedula, sede, nombre, direccion, divipola, celular, activo, creado_por, actualizado_por)
                            VALUES %s;
                            """,
                            a_insertar,
                            page_size=500,
                        )
                        # (2026-12-16) Los NACIDOS entran a su ruta: día con menos
                        # pacientes (batch, misma transacción).
                        _autoasignar_lote(
                            cur,
                            [(ced, nuevo["divipola"]) for _, ced, nuevo, _ in validas if ced not in actuales],
                            info,
                        )
                    if a_actualizar:
                        cols_p = ", ".join(f"{c} = v.{c}" for c in CAMPOS_PACIENTE)
                        execute_values(
                            cur,
                            f"""
                            UPDATE fmc.pacientes p SET {cols_p},
                                activo = v.activo, actualizado_por = v.actualizado_por, actualizado_en = now()
                            FROM (VALUES %s) AS v(cedula, {', '.join(CAMPOS_PACIENTE)}, activo, actualizado_por)
                            WHERE p.cedula = v.cedula;
                            """,
                            a_actualizar,
                            page_size=500,
                        )

                    resumen = {
                        "creados": len(a_insertar),
                        "actualizados": len(a_actualizar),
                        "sin_cambios": sum(1 for r in resultados if r["accion"] == "sin_cambios"),
                        "errores": len(errores),
                        "archivo": archivo.filename,
                    }
                    # Creados con su cédula: permite que el historial POR cédula
                    # muestre también el origen «creado por Excel» del paciente.
                    creados_audit = sorted({ced for _, ced, _, _ in validas if ced not in actuales})
                    _registrar_auditoria(cur, "carga_masiva", "paciente", "", info,
                                         {"resumen": resumen, "cambios": cambios_audit[:2000],
                                          "creados": creados_audit[:2000]})
        except HTTPException:
            raise
        except Exception:
            logger.exception("[FMC] Error importando pacientes")
            raise HTTPException(status_code=503, detail="Error importando el archivo.")

    return {
        "mensaje": f"{len(resultados)} filas procesadas, {len(errores)} con error",
        "procesadas": resultados,
        "errores": errores,
    }


# ── Plantilla y exportación Excel pacientes ───────────────────────────────────
def _estilo_encabezados(ws, columnas):
    fill = PatternFill(start_color="004d40", end_color="004d40", fill_type="solid")
    for i, col in enumerate(columnas, 1):
        celda = ws.cell(row=1, column=i, value=col)
        celda.font = Font(color="FFFFFF", bold=True)
        celda.fill = fill
        ws.column_dimensions[chr(64 + i)].width = 24


@router.get("/plantilla")
async def plantilla():
    """Plantilla .xlsx de pacientes con las 11 columnas del cliente."""
    wb = Workbook()
    ws = wb.active
    ws.title = "Pacientes"
    ws.append(CABECERAS_PACIENTES)
    _estilo_encabezados(ws, CABECERAS_PACIENTES)
    buffer = io.BytesIO()
    wb.save(buffer)
    buffer.seek(0)
    return Response(
        content=buffer.getvalue(),
        media_type=MEDIA_TYPE_XLSX,
        headers={
            "Content-Disposition": f"attachment; filename=plantilla_pacientes_fmc_{_hoy_colombia().strftime('%Y%m%d')}.xlsx",
            "Cache-Control": "no-cache, no-store, must-revalidate",
        },
    )


@router.get("/exportar-excel")
async def exportar_excel(
    usuario: str = Query(""),
    q: str = Query(""),
    sede: str = Query(""),
    cedi: str = Query(""),
    ruta: str = Query(""),
    activo: Optional[bool] = Query(True),
):
    """Exporta los pacientes (con los filtros activos) + las próximas 3 fechas
    de entrega — el «cómo van a ser los siguientes 3 meses» del cliente."""
    _asegurar_schema_fmc()
    info = _resolver_usuario(usuario)
    _requiere(info, PERFILES_FMC, "exportar pacientes FMC")

    condiciones, params = [], []
    if activo is not None:
        condiciones.append("p.activo = %s")
        params.append(activo)
    if q.strip():
        condiciones.append("(p.cedula ILIKE %s OR p.nombre ILIKE %s OR z.municipio ILIKE %s)")
        patron = f"%{q.strip()}%"
        params += [patron, patron, patron]
    if sede.strip():
        condiciones.append("p.sede ILIKE %s")
        params.append(f"%{sede.strip()}%")
    if cedi.strip():
        condiciones.append("z.cedi ILIKE %s")
        params.append(f"%{cedi.strip()}%")
    if ruta.strip():
        condiciones.append("z.ruta ILIKE %s")
        params.append(f"%{ruta.strip()}%")
    where = f"WHERE {' AND '.join(condiciones)}" if condiciones else ""

    try:
        with _conexion() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    f"""
                    SELECT p.*,
                           NULLIF(z.municipio, '') AS municipio,
                           NULLIF(z.departamento, '') AS departamento,
                           NULLIF(z.poblacion, '') AS poblacion,
                           NULLIF(z.ruta, '') AS ruta,
                           NULLIF(z.cedi, '') AS cedi,
                           {_SQL_PROXIMAS}
                    FROM fmc.pacientes p {_SQL_ZONA} {where}
                    ORDER BY p.nombre, p.cedula;
                    """,
                    params,
                )
                filas = [_serializar_paciente(f) for f in cur.fetchall()]
    except Exception:
        logger.exception("[FMC] Error exportando pacientes")
        raise HTTPException(status_code=503, detail="Error exportando los pacientes.")

    wb = Workbook()
    ws = wb.active
    ws.title = "Pacientes"
    # El Excel de SALIDA mantiene las columnas de zona (consultadas del
    # catálogo por la llave divipola) porque son las que el cliente lee, más el
    # ESTADO del paciente (VIGENTE/INACTIVO — el mismo valor que acepta el
    # importador, para ida y vuelta).
    columnas = (["SEDE", "NOMBRE", "CEDULA", "DIRECCION", "DIVIPOLA", "CELULAR", "ESTADO",
                 "DEPARTAMENTO", "MUNICIPIO", "POBLACION", "RUTA", "CEDI"]
                + ["PROXIMA ENTREGA 1", "PROXIMA ENTREGA 2", "PROXIMA ENTREGA 3"])
    ws.append(columnas)
    _estilo_encabezados(ws, columnas)
    claves = ["sede", "nombre", "cedula", "direccion", "divipola", "celular",
              "departamento", "municipio", "poblacion", "ruta", "cedi"]
    for f in filas:
        prox = f.get("proximas") or []
        estado = "INACTIVO" if f.get("activo") is False else "VIGENTE"
        ws.append([f.get(c, "") or "" for c in claves[:6]] + [estado]
                  + [f.get(c, "") or "" for c in claves[6:]]
                  + prox[:3] + [""] * max(0, 3 - len(prox)))

    buffer = io.BytesIO()
    wb.save(buffer)
    buffer.seek(0)
    return Response(
        content=buffer.getvalue(),
        media_type=MEDIA_TYPE_XLSX,
        headers={
            "Content-Disposition": f"attachment; filename=pacientes_fmc_{_hoy_colombia().strftime('%Y%m%d')}.xlsx",
            "Cache-Control": "no-cache, no-store, must-revalidate",
        },
    )


# ── Programación de entregas ──────────────────────────────────────────────────
@router.get("/programacion")
async def programacion(
    usuario: str = Query(""),
    cedula: str = Query("", description="Vacío = todos los pacientes"),
    desde: str = Query("", description="Por defecto hoy"),
    hasta: str = Query("", description="Por defecto hoy + 3 meses"),
    historial: bool = Query(False, description="True = fechas pasadas/canceladas (desc)"),
    skip: int = Query(0, ge=0),
    limit: int = Query(200, ge=1, le=1000),
):
    """Fechas de entrega. Vista normal: próximas (≥ hoy, ≤ +3 meses, asc).
    ``historial=1``: el resto (fecha < hoy o estado CANCELADA), desc."""
    _asegurar_schema_fmc()
    info = _resolver_usuario(usuario)
    _requiere(info, PERFILES_FMC, "ver la programación de entregas")

    try:
        f_desde = _fecha_o_hoy(desde)
        f_hasta = _parsear_fecha(hasta) if hasta else f_desde + timedelta(days=92)
        ced = re.sub(r"\D", "", cedula)
    except HTTPException:
        raise

    rango = (
        "e.fecha_entrega >= %s AND e.fecha_entrega <= %s"
        if not historial
        else "(e.fecha_entrega < %s OR e.fecha_entrega > %s OR e.estado = 'CANCELADA')"
    )
    condiciones = [rango]
    params: list = [f_desde, f_hasta]
    if ced:
        condiciones.append("e.cedula = %s")
        params.append(ced)
    orden = "ASC" if not historial else "DESC"
    where = " AND ".join(condiciones)

    try:
        with _conexion() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(f"SELECT COUNT(*) AS n FROM fmc.programacion_entregas e WHERE {where}", params)
                total = cur.fetchone()["n"]
                cur.execute(
                    f"""
                    SELECT e.*, p.nombre AS nombre_paciente
                    FROM fmc.programacion_entregas e
                    JOIN fmc.pacientes p ON p.cedula = e.cedula
                    WHERE {where}
                    ORDER BY e.fecha_entrega {orden}, e.cedula
                    LIMIT %s OFFSET %s;
                    """,
                    params + [limit, skip],
                )
                items = [_serializar_prog(f) for f in cur.fetchall()]
        return {"total": total, "desde": f_desde.isoformat(), "hasta": f_hasta.isoformat(),
                "items": items}
    except HTTPException:
        raise
    except Exception:
        logger.exception("[FMC] Error consultando programación")
        raise HTTPException(status_code=503, detail="Error consultando la programación.")


@router.post("/programacion/agregar")
async def programacion_agregar(req: ProgramacionRequest):
    _asegurar_schema_fmc()
    info = _resolver_usuario(req.usuario)
    _requiere(info, PERFILES_PROG, "agregar fechas de entrega")

    cedula = _validar_cedula(req.cedula)
    fecha = _parsear_fecha(req.fecha_entrega)
    estado = (req.estado or "PROGRAMADA").strip().upper()
    if estado not in ESTADOS_PROG:
        raise HTTPException(status_code=422, detail=f"Estado '{req.estado}' inválido. Use: {', '.join(sorted(ESTADOS_PROG))}.")

    try:
        with _conexion() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                paciente = _obtener_paciente(cur, cedula, incluir_inactivos=True)
                if not paciente:
                    raise HTTPException(status_code=404, detail=f"No existe paciente con cédula {cedula}.")
                cur.execute(
                    """
                    INSERT INTO fmc.programacion_entregas (cedula, fecha_entrega, estado, nota, creado_por, actualizado_por)
                    VALUES (%s, %s, %s, %s, %s, %s) RETURNING *;
                    """,
                    [cedula, fecha, estado, _limpiar_texto(req.nota), info["usuario"], info["usuario"]],
                )
                fila = dict(cur.fetchone())
                _registrar_auditoria(cur, "creacion", "programacion", cedula, info,
                                     {"snapshot": _serializar_prog(fila)})
        return {"mensaje": "Fecha agregada", "programacion": _serializar_prog(fila)}
    except HTTPException:
        raise
    except Exception as e:
        if "uq_fmc_prog_cedula_fecha" in str(e):
            raise HTTPException(status_code=409, detail=f"El paciente ya tiene programada la fecha {fecha.isoformat()}.")
        logger.exception("[FMC] Error agregando programación")
        raise HTTPException(status_code=503, detail="Error agregando la fecha.")


@router.put("/programacion/editar")
async def programacion_editar(req: ProgramacionEditarRequest, id: int = Query(...), usuario: str = Query("")):
    _asegurar_schema_fmc()
    info = _resolver_usuario(usuario)
    _requiere(info, PERFILES_PROG, "editar fechas de entrega")

    if req.estado is not None:
        estado = req.estado.strip().upper()
        if estado not in ESTADOS_PROG:
            raise HTTPException(status_code=422, detail=f"Estado '{req.estado}' inválido. Use: {', '.join(sorted(ESTADOS_PROG))}.")

    try:
        with _conexion() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("SELECT * FROM fmc.programacion_entregas WHERE id = %s;", [id])
                actual = cur.fetchone()
                if not actual:
                    raise HTTPException(status_code=404, detail="Fecha de entrega no encontrada.")

                nuevo = {}
                if req.fecha_entrega is not None:
                    nuevo["fecha_entrega"] = _parsear_fecha(req.fecha_entrega)
                if req.estado is not None:
                    nuevo["estado"] = req.estado.strip().upper()
                if req.nota is not None:
                    nuevo["nota"] = _limpiar_texto(req.nota)
                if not nuevo:
                    return {"mensaje": "Sin cambios por aplicar", "programacion": _serializar_prog(actual)}

                # Colisión: la nueva fecha ya existe para el mismo paciente.
                nueva_fecha = nuevo.get("fecha_entrega", actual["fecha_entrega"])
                if "fecha_entrega" in nuevo and nueva_fecha != actual["fecha_entrega"]:
                    cur.execute(
                        "SELECT 1 FROM fmc.programacion_entregas WHERE cedula = %s AND fecha_entrega = %s AND id <> %s;",
                        [actual["cedula"], nueva_fecha, id],
                    )
                    if cur.fetchone():
                        raise HTTPException(
                            status_code=409,
                            detail=f"El paciente ya tiene otra entrega el {nueva_fecha.isoformat()}: "
                                   "edite esa o elimine una de las dos.",
                        )

                sets = ", ".join(f"{c} = %s" for c in nuevo)
                cur.execute(
                    f"""
                    UPDATE fmc.programacion_entregas SET {sets},
                        actualizado_por = %s, actualizado_en = now()
                    WHERE id = %s RETURNING *;
                    """,
                    list(nuevo.values()) + [info["usuario"], id],
                )
                fila = dict(cur.fetchone())
                anterior_limpio = {k: (v.isoformat() if hasattr(v, "isoformat") else v)
                                   for k, v in dict(actual).items()}
                nuevo_limpio = {k: (v.isoformat() if hasattr(v, "isoformat") else v)
                                for k, v in fila.items()}
                cambios = _diff_campos(anterior_limpio, nuevo_limpio, ignorar={"nombre_paciente"})
                _registrar_auditoria(cur, "edicion", "programacion", actual["cedula"], info,
                                     {"campos": cambios, "programacion_id": id})
        return {"mensaje": "Fecha actualizada", "programacion": _serializar_prog(fila)}
    except HTTPException:
        raise
    except Exception:
        logger.exception("[FMC] Error editando programación %s", id)
        raise HTTPException(status_code=503, detail="Error actualizando la fecha.")


@router.delete("/programacion/eliminar")
async def programacion_eliminar(id: int = Query(...), usuario: str = Query("")):
    _asegurar_schema_fmc()
    info = _resolver_usuario(usuario)
    _requiere(info, PERFILES_PROG, "eliminar fechas de entrega")

    try:
        with _conexion() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("SELECT * FROM fmc.programacion_entregas WHERE id = %s;", [id])
                actual = cur.fetchone()
                if not actual:
                    raise HTTPException(status_code=404, detail="Fecha de entrega no encontrada.")
                cur.execute("DELETE FROM fmc.programacion_entregas WHERE id = %s;", [id])
                _registrar_auditoria(cur, "eliminacion", "programacion", actual["cedula"], info,
                                     {"snapshot": _serializar_prog(dict(actual))})
        return {"mensaje": f"Entrega del {actual['fecha_entrega'].isoformat()} eliminada"}
    except HTTPException:
        raise
    except Exception:
        logger.exception("[FMC] Error eliminando programación %s", id)
        raise HTTPException(status_code=503, detail="Error eliminando la fecha.")


@router.post("/programacion/importar-excel")
async def programacion_importar_excel(archivo: UploadFile = File(...), usuario: str = Query("")):
    """Carga masiva de fechas (upsert por cédula+fecha: actualiza la nota).
    Columnas: CEDULA, FECHA ENTREGA (DD/MM/AAAA), NOTA (opcional)."""
    _asegurar_schema_fmc()
    info = _resolver_usuario(usuario)
    _requiere(info, PERFILES_PROG, "importar la programación de entregas")
    return _importar_programacion_impl(await archivo.read(), archivo.filename or "", info)


def _importar_programacion_impl(contenido: bytes, nombre_archivo: str, info: dict, origen: str = ""):
    """Lógica del importador de programación, COMPARTIDA con la semilla de la
    planeación (rutas/fmc_planeacion.py la llama con ``origen="semilla"`` y
    permisos ADMIN/ANALISTA). Todo-o-nada; upsert batch con UN evento de
    auditoría (``detalle.origen`` distingue qué flujo la llamó)."""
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

    cabeceras = {_norm_col(c): i for i, c in enumerate(filas[0]) if c is not None}
    col_ced = next((cabeceras[k] for k in ("cedula",) if k in cabeceras), None)
    col_fecha = next((cabeceras[k] for k in (
        "fecha entrega", "fecha", "fecha de entrega",
        "fecha entrega (dd/mm/aaaa)",   # la cabecera exacta de NUESTRA plantilla
    ) if k in cabeceras), None)
    col_nota = next((cabeceras[k] for k in ("nota", "notas", "observacion") if k in cabeceras), None)
    if col_ced is None or col_fecha is None:
        raise HTTPException(
            status_code=422,
            detail="El archivo debe tener las columnas CEDULA y FECHA ENTREGA. Use la plantilla descargable.",
        )

    def celda(fila, idx):
        return _celda_texto(fila[idx]) if idx is not None and idx < len(fila) else ""

    # ── Fase 1: validar TODO en memoria ────────────────────────────────────────
    resultados, errores, vistos, validas = [], [], set(), []
    for n, fila in enumerate(filas[1:], start=2):
        if fila is None or all(v is None or str(v).strip() == "" for v in fila):
            continue
        try:
            cedula = _validar_cedula(celda(fila, col_ced))
            fecha = _parsear_fecha(fila[col_fecha] if col_fecha < len(fila) else None,
                                   "La fecha de entrega")
            clave = (cedula, fecha.isoformat())
            if clave in vistos:
                raise HTTPException(422, detail=f"La cédula {cedula} con fecha {fecha.isoformat()} está repetida en el archivo.")
            nota = _limpiar_texto(celda(fila, col_nota))
        except HTTPException as e:
            errores.append({"fila": n, "cedula": celda(fila, col_ced), "detalle": str(e.detail)})
            continue
        vistos.add(clave)
        validas.append((n, cedula, fecha, nota))

    # TODO-O-NADA para errores de fila (misma decisión del usuario).
    if errores:
        raise HTTPException(
            status_code=422,
            detail={
                "mensaje": f"El archivo tiene {len(errores)} fila{'s' if len(errores) != 1 else ''} con error. "
                           f"NADA fue cargado: corrija las filas y vuelva a subir el archivo.",
                "errores": errores[:500],
                "total_errores": len(errores),
            },
        )

    # ── Fase 2: BD en BATCH (mismo fix de performance: upsert masivo con
    # execute_values + UN evento de auditoría; antes, 3 roundtrips por fila) ───
    if validas:
        try:
            with _conexion() as conn:
                with conn.cursor(cursor_factory=RealDictCursor) as cur:
                    # Pacientes existentes en UNA query (FK).
                    cedulas = {c for _, c, _, _ in validas}
                    cur.execute(
                        "SELECT cedula FROM fmc.pacientes WHERE cedula = ANY(%s);",
                        [list(cedulas)],
                    )
                    existen = {f["cedula"] for f in cur.fetchall()}
                    for n, cedula, _, _ in validas:
                        if cedula not in existen:
                            errores.append({"fila": n, "cedula": cedula,
                                            "detalle": "No existe un paciente con esa cédula."})
                    if errores:
                        raise HTTPException(
                            status_code=422,
                            detail={
                                "mensaje": f"El archivo tiene {len(errores)} fila{'s' if len(errores) != 1 else ''} con error. "
                                           f"NADA fue cargado: corrija las filas y vuelva a subir el archivo.",
                                "errores": errores[:500],
                                "total_errores": len(errores),
                            },
                        )
                    validas = [v for v in validas if v[1] in existen]
                    resultados = [{"fila": n, "cedula": c, "fecha": f.isoformat(), "accion": ""}
                                  for n, c, f, _ in validas]

                    args = [(c, f, nota, info["usuario"], info["usuario"])
                            for _, c, f, nota in validas]
                    # execute_values con fetch=True devuelve (creado, ...) por fila:
                    # xmax = 0 → INSERT (nueva); xmax ≠ 0 → UPDATE (existía).
                    filas_ret = execute_values(
                        cur,
                        """
                        INSERT INTO fmc.programacion_entregas (cedula, fecha_entrega, nota, creado_por, actualizado_por)
                        VALUES %s
                        ON CONFLICT (cedula, fecha_entrega)
                        DO UPDATE SET nota = EXCLUDED.nota,
                                      actualizado_por = EXCLUDED.actualizado_por,
                                      actualizado_en = now()
                        RETURNING (xmax = 0) AS creado;
                        """,
                        args,
                        template="(%s, %s, %s, %s, %s)",
                        page_size=500,
                        fetch=True,
                    )
                    creadas = 0
                    for r, (n, c, f, _) in zip(filas_ret, validas):
                        # RealDictCursor → dicts; cursor plano → tuplas.
                        creado = r["creado"] if isinstance(r, dict) else r[0]
                        if creado:
                            creadas += 1
                            next(x for x in resultados if x["fila"] == n)["accion"] = "creada"
                        else:
                            next(x for x in resultados if x["fila"] == n)["accion"] = "actualizada"

                    resumen = {
                        "creadas": creadas,
                        "actualizadas": len(resultados) - creadas,
                        "errores": len(errores),
                        "archivo": nombre_archivo,
                    }
                    if resultados:
                        detalle_aud = {"resumen": resumen, "filas": [
                            {"fila": r["fila"], "cedula": r["cedula"],
                             "fecha": r["fecha"], "accion": r["accion"]}
                            for r in resultados[:2000]
                        ]}
                        if origen:
                            detalle_aud["origen"] = origen
                        _registrar_auditoria(cur, "carga_masiva", "programacion", "", info, detalle_aud)
        except HTTPException:
            raise
        except Exception:
            logger.exception("[FMC] Error importando programación")
            raise HTTPException(status_code=503, detail="Error importando el archivo.")

    return {
        "mensaje": f"{len(resultados)} filas procesadas, {len(errores)} con error",
        "procesadas": resultados,
        "errores": errores,
    }


class PlanificarDivipolaRequest(BaseModel):
    usuario: str = ""   # legacy tests; en producción se ignora (actor del JWT)
    divipola: str
    fechas: list[str]           # YYYY-MM-DD o DD/MM/YYYY, las que sean
    nota: str = ""


@router.post("/programacion/planificar-divipola")
async def programacion_planificar_divipola(req: PlanificarDivipolaRequest):
    """(2026-12-14) Planificación POR ZONA: aplica la lista de fechas a TODOS
    los pacientes ACTIVOS de la divipola (una zona puede visitarse varias veces
    al mes — simplemente agrega varias fechas). Las fechas que un paciente ya
    tiene NO se tocan (no duplica ni sobrescribe). Solo equipo Integra."""
    _asegurar_schema_fmc()
    info = _resolver_usuario(req.usuario)
    _requiere(info, PERFILES_PROG, "planificar entregas por divipola")

    div = re.sub(r"\D", "", req.divipola or "")
    if not re.fullmatch(r"\d{3,10}", div):
        raise HTTPException(status_code=422, detail=f"Divipola '{req.divipola}' inválida.")
    if not req.fechas:
        raise HTTPException(status_code=422, detail="Agregue al menos una fecha.")
    fechas = sorted({_parsear_fecha(f, "La fecha") for f in req.fechas})
    nota = _limpiar_texto(req.nota)

    try:
        with _conexion() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("SELECT municipio, ruta FROM fmc.divipolas WHERE divipola = %s;", [div])
                zona = cur.fetchone()
                if not zona:
                    raise HTTPException(
                        status_code=404,
                        detail=f"La divipola {div} no está en el catálogo. Cree el paciente/la divipola primero.",
                    )
                cur.execute(
                    "SELECT cedula FROM fmc.pacientes WHERE divipola = %s AND activo;",
                    [div],
                )
                cedulas = [f["cedula"] for f in cur.fetchall()]
                if not cedulas:
                    return {"mensaje": f"La divipola {div} ({zona['municipio'] or 'sin municipio'}) no tiene pacientes activos.",
                            "pacientes": 0, "creadas": 0, "omitidas": 0, "fechas": [f.isoformat() for f in fechas]}

                # Filas ya existentes (cedula, fecha) para poder reportar omitidas.
                cur.execute(
                    """
                    SELECT cedula, fecha_entrega FROM fmc.programacion_entregas
                    WHERE cedula = ANY(%s) AND fecha_entrega = ANY(%s);
                    """,
                    [cedulas, fechas],
                )
                existen = {(f["cedula"], f["fecha_entrega"]) for f in cur.fetchall()}

                nuevas = [(c, f, nota, info["usuario"], info["usuario"])
                          for c in cedulas for f in fechas if (c, f) not in existen]
                if nuevas:
                    execute_values(
                        cur,
                        """
                        INSERT INTO fmc.programacion_entregas
                            (cedula, fecha_entrega, nota, creado_por, actualizado_por)
                        VALUES %s
                        ON CONFLICT (cedula, fecha_entrega) DO NOTHING;
                        """,
                        nuevas,
                        page_size=500,
                    )
                omitidas = len(cedulas) * len(fechas) - len(nuevas)
                _registrar_auditoria(cur, "carga_masiva", "programacion", "", info, {
                    "origen": "planificar_divipola",
                    "resumen": {"divipola": div, "pacientes": len(cedulas), "creadas": len(nuevas),
                                "omitidas": omitidas, "fechas": [f.isoformat() for f in fechas]},
                })
        return {
            "mensaje": f"{zona['municipio'] or div} ({zona['ruta'] or 'sin ruta'}): "
                       f"{len(nuevas)} entregas programadas para {len(cedulas)} pacientes "
                       f"({omitidas} ya existían y no se tocaron).",
            "divipola": div,
            "pacientes": len(cedulas),
            "creadas": len(nuevas),
            "omitidas": omitidas,
            "fechas": [f.isoformat() for f in fechas],
        }
    except HTTPException:
        raise
    except Exception:
        logger.exception("[FMC] Error planificando divipola %s", div)
        raise HTTPException(status_code=503, detail="Error planificando la divipola.")


@router.get("/programacion/plantilla")
async def programacion_plantilla():
    wb = Workbook()
    ws = wb.active
    ws.title = "Programacion"
    ws.append(CABECERAS_PROGRAMACION)
    _estilo_encabezados(ws, CABECERAS_PROGRAMACION)
    buffer = io.BytesIO()
    wb.save(buffer)
    buffer.seek(0)
    return Response(
        content=buffer.getvalue(),
        media_type=MEDIA_TYPE_XLSX,
        headers={
            "Content-Disposition": f"attachment; filename=plantilla_programacion_fmc_{_hoy_colombia().strftime('%Y%m%d')}.xlsx",
            "Cache-Control": "no-cache, no-store, must-revalidate",
        },
    )


# ── Auditoría (solo equipo Integra) ───────────────────────────────────────────
@router.get("/auditoria")
async def auditoria(
    usuario: str = Query(""),
    entidad: str = Query("", description="paciente | programacion"),
    cedula: str = Query(""),
    accion: str = Query(""),
    limit: int = Query(200, ge=1, le=1000),
    skip: int = Query(0, ge=0),
):
    """Trazabilidad de TODA escritura del módulo (incluye lo que hizo el
    cliente: actor_origen = CLIENTE). Visor interno."""
    _asegurar_schema_fmc()
    info = _resolver_usuario(usuario)
    _requiere(info, PERFILES_PROG, "ver la auditoría de pacientes FMC")

    condiciones, params = [], []
    if entidad.strip():
        condiciones.append("entidad = %s")
        params.append(entidad.strip().lower())
    ced = re.sub(r"\D", "", cedula)
    if ced:
        # El historial por cédula debe incluir también los cambios hechos por
        # CARGA MASIVA (el evento lleva cedula='' y las cédulas van DENTRO del
        # JSONB: cambios[] de pacientes y filas[] de programación) — contención
        # JSONB para atraparlos.
        condiciones.append(
            "(cedula = %s OR (accion = 'carga_masiva' AND ("
            "detalle @> %s OR detalle @> %s OR detalle->'creados' ? %s "
            "OR detalle->'divipolas' ? %s)))"
        )
        params += [
            ced,
            psycopg2.extras.Json({"cambios": [{"cedula": ced}]}),
            psycopg2.extras.Json({"filas": [{"cedula": ced}]}),
            ced,
            ced,   # divipolas creadas por carga masiva (detalle.divipolas[])
        ]
    if accion.strip():
        condiciones.append("accion = %s")
        params.append(accion.strip().lower())
    where = f"WHERE {' AND '.join(condiciones)}" if condiciones else ""

    try:
        with _conexion() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(f"SELECT COUNT(*) AS n FROM fmc.auditoria {where}", params)
                total = cur.fetchone()["n"]
                cur.execute(
                    f"SELECT * FROM fmc.auditoria {where} ORDER BY fecha DESC, id DESC LIMIT %s OFFSET %s;",
                    params + [limit, skip],
                )
                items = []
                for f in cur.fetchall():
                    d = dict(f)
                    d["fecha"] = d["fecha"].isoformat() if hasattr(d["fecha"], "isoformat") else d["fecha"]
                    items.append(d)
        return {"total": total, "items": items}
    except Exception:
        logger.exception("[FMC] Error consultando auditoría")
        raise HTTPException(status_code=503, detail="Error consultando la auditoría.")


# ── Catálogo de Divipolas → Ruta (la ruta del paciente depende de la divipola) ─
# Lectura para todos los del módulo (el autollenado del formulario de paciente
# lo usa también el CLIENTE_FMC); escritura/Excel SOLO equipo Integra.
# ⚠️ Estos endpoints van ANTES del catch-all GET /{cedula} (registro en orden).
CAMPOS_DIVIPOLA = ["municipio", "departamento", "poblacion", "ruta", "cedi"]
CABECERAS_DIVIPOLAS = [
    "DIVIPOLA", "MUNICIPIO", "DEPARTAMENTO", "POBLACION", "RUTA", "CEDI",
    "LEADTIME URG", "LEADTIME FRL",
]


def _validar_divipola(valor) -> str:
    v = re.sub(r"\D", "", str(valor or ""))
    if not re.fullmatch(r"\d{3,10}", v):
        raise HTTPException(
            status_code=422,
            detail=f"Divipola '{valor}' inválida: debe tener entre 3 y 10 dígitos (ej: 11001).",
        )
    return v


def _leadtime(v, campo: str) -> Optional[int]:
    if v is None or str(v).strip() == "":
        return None
    try:
        n = int(float(str(v).strip()))
    except ValueError:
        raise HTTPException(status_code=422, detail=f"{campo} debe ser un número entero de días.")
    if n < 0:
        raise HTTPException(status_code=422, detail=f"{campo} no puede ser negativo.")
    return n


class DivipolaRequest(BaseModel):
    usuario: str = ""   # legacy tests; en producción se ignora (actor del JWT)
    divipola: str
    municipio: str = ""
    departamento: str = ""
    poblacion: str = ""
    ruta: str = ""
    cedi: str = ""
    leadtime_urg: Optional[int] = None
    leadtime_frl: Optional[int] = None


@router.get("/divipolas")
async def divipolas_listar(
    usuario: str = Query(""),
    q: str = Query("", description="Busca por divipola, municipio o ruta (contiene)"),
    skip: int = Query(0, ge=0),
    limit: int = Query(100, ge=1, le=500),
):
    """Catálogo paginado de divipolas → ruta/CEDI/leadtimes."""
    _asegurar_schema_fmc()
    info = _resolver_usuario(usuario)
    _requiere(info, PERFILES_FMC, "ver el catálogo de divipolas FMC")

    condiciones, params = [], []
    if q.strip():
        condiciones.append("(d.divipola ILIKE %s OR d.municipio ILIKE %s OR d.ruta ILIKE %s)")
        patron = f"%{q.strip()}%"
        params += [patron, patron, patron]
    where = f"WHERE {' AND '.join(condiciones)}" if condiciones else ""
    try:
        with _conexion() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(f"SELECT COUNT(*) AS n FROM fmc.divipolas d {where}", params)
                total = cur.fetchone()["n"]
                cur.execute(
                    f"SELECT * FROM fmc.divipolas d {where} ORDER BY d.departamento, d.municipio LIMIT %s OFFSET %s;",
                    params + [limit, skip],
                )
                items = []
                for f in cur.fetchall():
                    fila = dict(f)
                    for k in ("creado_en", "actualizado_en"):
                        if hasattr(fila.get(k), "isoformat"):
                            fila[k] = fila[k].isoformat()
                    items.append(fila)
        return {"total": total, "skip": skip, "limit": limit, "items": items}
    except HTTPException:
        raise
    except Exception:
        logger.exception("[FMC] Error listando divipolas")
        raise HTTPException(status_code=503, detail="Error consultando el catálogo de divipolas.")


@router.get("/divipolas/por-divipola")
async def divipolas_lookup(usuario: str = Query(""), divipola: str = Query(...)):
    """Lookup de AUTO-LLENADO del formulario de paciente: dado el código
    divipola devuelve municipio/departamento/población/ruta/CEDI. None si no existe."""
    _asegurar_schema_fmc()
    info = _resolver_usuario(usuario)
    _requiere(info, PERFILES_FMC, "consultar divipolas FMC")
    div = re.sub(r"\D", "", divipola)
    if not div:
        return {"encontrada": False}
    try:
        with _conexion() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("SELECT * FROM fmc.divipolas WHERE divipola = %s;", [div])
                fila = cur.fetchone()
        if not fila:
            return {"encontrada": False}
        return {"encontrada": True, "divipola": dict(fila)}
    except Exception:
        logger.exception("[FMC] Error consultando divipola %s", div)
        raise HTTPException(status_code=503, detail="Error consultando la divipola.")


@router.post("/divipolas/crear")
async def divipolas_crear(req: DivipolaRequest):
    _asegurar_schema_fmc()
    info = _resolver_usuario(req.usuario)
    _requiere(info, PERFILES_PROG, "crear divipolas FMC")

    div = _validar_divipola(req.divipola)
    valores = {c: _limpiar_texto(getattr(req, c)) for c in CAMPOS_DIVIPOLA}
    try:
        with _conexion() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("SELECT 1 FROM fmc.divipolas WHERE divipola = %s;", [div])
                if cur.fetchone():
                    raise HTTPException(status_code=409, detail=f"La divipola {div} ya existe en el catálogo.")
                cur.execute(
                    """
                    INSERT INTO fmc.divipolas
                        (divipola, municipio, departamento, poblacion, ruta, cedi,
                         leadtime_urg, leadtime_frl, creado_por, actualizado_por)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING *;
                    """,
                    [div] + [valores[c] for c in CAMPOS_DIVIPOLA]
                    + [req.leadtime_urg, req.leadtime_frl, info["usuario"], info["usuario"]],
                )
                fila = dict(cur.fetchone())
                _registrar_auditoria(cur, "creacion", "divipola", div, info,
                                     {"snapshot": {k: v for k, v in fila.items() if not hasattr(v, "isoformat")}})
        return {"mensaje": "Divipola creada", "divipola": fila}
    except HTTPException:
        raise
    except Exception:
        logger.exception("[FMC] Error creando divipola %s", div)
        raise HTTPException(status_code=503, detail="Error creando la divipola.")


@router.put("/divipolas/editar")
async def divipolas_editar(req: DivipolaRequest, divipola: str = Query(...)):
    """La divipola (código) NO es editable: es la llave del catálogo."""
    _asegurar_schema_fmc()
    info = _resolver_usuario(req.usuario)
    _requiere(info, PERFILES_PROG, "editar divipolas FMC")

    div = _validar_divipola(divipola)
    try:
        with _conexion() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("SELECT * FROM fmc.divipolas WHERE divipola = %s;", [div])
                actual = cur.fetchone()
                if not actual:
                    raise HTTPException(status_code=404, detail="Divipola no encontrada.")
                nuevo = {c: _limpiar_texto(getattr(req, c)) for c in CAMPOS_DIVIPOLA}
                nuevo["leadtime_urg"] = req.leadtime_urg
                nuevo["leadtime_frl"] = req.leadtime_frl
                cambios = _diff_campos(
                    {c: actual.get(c) for c in list(CAMPOS_DIVIPOLA) + ["leadtime_urg", "leadtime_frl"]},
                    nuevo,
                )
                if not cambios:
                    return {"mensaje": "Sin cambios por aplicar", "divipola": dict(actual)}
                sets = ", ".join(f"{c} = %s" for c in nuevo)
                cur.execute(
                    f"""
                    UPDATE fmc.divipolas SET {sets},
                        actualizado_por = %s, actualizado_en = now()
                    WHERE divipola = %s RETURNING *;
                    """,
                    list(nuevo.values()) + [info["usuario"], div],
                )
                fila = dict(cur.fetchone())
                _registrar_auditoria(cur, "edicion", "divipola", div, info, {"campos": cambios})
        return {"mensaje": "Divipola actualizada", "divipola": fila}
    except HTTPException:
        raise
    except Exception:
        logger.exception("[FMC] Error editando divipola %s", div)
        raise HTTPException(status_code=503, detail="Error actualizando la divipola.")


@router.delete("/divipolas/eliminar")
async def divipolas_eliminar(divipola: str = Query(...), usuario: str = Query("")):
    """Borrado REAL (es un catálogo): snapshot completo en auditoría."""
    _asegurar_schema_fmc()
    info = _resolver_usuario(usuario)
    _requiere(info, PERFILES_PROG, "eliminar divipolas FMC")

    div = _validar_divipola(divipola)
    try:
        with _conexion() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("SELECT * FROM fmc.divipolas WHERE divipola = %s;", [div])
                actual = cur.fetchone()
                if not actual:
                    raise HTTPException(status_code=404, detail="Divipola no encontrada.")
                cur.execute("DELETE FROM fmc.divipolas WHERE divipola = %s;", [div])
                _registrar_auditoria(cur, "eliminacion", "divipola", div, info,
                                     {"snapshot": {k: v for k, v in dict(actual).items() if not hasattr(v, "isoformat")}})
        return {"mensaje": f"Divipola {div} eliminada del catálogo"}
    except HTTPException:
        raise
    except Exception:
        logger.exception("[FMC] Error eliminando divipola %s", div)
        raise HTTPException(status_code=503, detail="Error eliminando la divipola.")


@router.post("/divipolas/importar-excel")
async def divipolas_importar_excel(archivo: UploadFile = File(...), usuario: str = Query("")):
    """Upsert por divipola; valida fila a fila sin abortar el resto."""
    _asegurar_schema_fmc()
    info = _resolver_usuario(usuario)
    _requiere(info, PERFILES_PROG, "importar el catálogo de divipolas")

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

    cabeceras = {_norm_col(c): i for i, c in enumerate(filas[0]) if c is not None}
    col_div = next((cabeceras[k] for k in ("divipola",) if k in cabeceras), None)
    col_mun = next((cabeceras[k] for k in ("municipio", "ciudad") if k in cabeceras), None)
    col_dpto = next((cabeceras[k] for k in ("departamento", "dpto", "depto") if k in cabeceras), None)
    col_pob = next((cabeceras[k] for k in ("poblacion",) if k in cabeceras), None)
    col_ruta = next((cabeceras[k] for k in ("ruta",) if k in cabeceras), None)
    col_cedi = next((cabeceras[k] for k in ("cedi",) if k in cabeceras), None)
    col_urg = next((cabeceras[k] for k in ("leadtime urg", "lead time urg", "leadtime urgencia") if k in cabeceras), None)
    col_frl = next((cabeceras[k] for k in ("leadtime frl", "lead time frl") if k in cabeceras), None)
    if col_div is None:
        raise HTTPException(
            status_code=422,
            detail="El archivo debe tener la columna DIVIPOLA. Use la plantilla descargable.",
        )

    def celda(fila, idx):
        return _celda_texto(fila[idx]) if idx is not None and idx < len(fila) else ""

    # ── Fase 1: validar TODO en memoria ────────────────────────────────────────
    resultados, errores, vistos, validas = [], [], set(), []
    for n, fila in enumerate(filas[1:], start=2):
        if fila is None or all(v is None or str(v).strip() == "" for v in fila):
            continue
        try:
            div = _validar_divipola(celda(fila, col_div))
            if div in vistos:
                raise HTTPException(422, detail=f"La divipola {div} aparece repetida en el archivo.")
            nuevo = {c: _limpiar_texto(celda(fila, idx)) for c, idx in
                     [("municipio", col_mun), ("departamento", col_dpto), ("poblacion", col_pob),
                      ("ruta", col_ruta), ("cedi", col_cedi)] if idx is not None}
            urg = _leadtime(celda(fila, col_urg), "Leadtime URG") if col_urg is not None else None
            frl = _leadtime(celda(fila, col_frl), "Leadtime FRL") if col_frl is not None else None
        except HTTPException as e:
            errores.append({"fila": n, "divipola": celda(fila, col_div), "detalle": str(e.detail)})
            continue
        vistos.add(div)
        validas.append((n, div, nuevo, urg, frl))

    # TODO-O-NADA para errores de fila (misma decisión del usuario).
    if errores:
        raise HTTPException(
            status_code=422,
            detail={
                "mensaje": f"El archivo tiene {len(errores)} fila{'s' if len(errores) != 1 else ''} con error. "
                           f"NADA fue cargado: corrija las filas y vuelva a subir el archivo.",
                "errores": errores[:500],
                "total_errores": len(errores),
            },
        )

    # ── Fase 2: BD en BATCH (mismo fix de performance que pacientes: el PG
    # remoto hacía 3 roundtrips por fila → 10 min para mil registros) ──────────
    if validas:
        try:
            with _conexion() as conn:
                with conn.cursor(cursor_factory=RealDictCursor) as cur:
                    cur.execute(
                        "SELECT * FROM fmc.divipolas WHERE divipola = ANY(%s);",
                        [[d for _, d, _, _, _ in validas]],
                    )
                    actuales = {f["divipola"]: dict(f) for f in cur.fetchall()}

                    a_insertar, a_actualizar, cambios_audit = [], [], []
                    for n, div, nuevo, urg, frl in validas:
                        actual = actuales.get(div)
                        fila_completa = {**{c: nuevo.get(c, "") for c in CAMPOS_DIVIPOLA},
                                         "leadtime_urg": urg, "leadtime_frl": frl}
                        if actual is None:
                            a_insertar.append(
                                (div, nuevo.get("municipio", ""), nuevo.get("departamento", ""),
                                 nuevo.get("poblacion", ""), nuevo.get("ruta", ""), nuevo.get("cedi", ""),
                                 urg, frl, info["usuario"], info["usuario"])
                            )
                            resultados.append({"fila": n, "divipola": div, "accion": "creada"})
                        else:
                            cambios = _diff_campos(
                                {c: actual.get(c) for c in list(CAMPOS_DIVIPOLA) + ["leadtime_urg", "leadtime_frl"]},
                                fila_completa,
                            )
                            if cambios:
                                a_actualizar.append(
                                    (div, fila_completa["municipio"], fila_completa["departamento"],
                                     fila_completa["poblacion"], fila_completa["ruta"], fila_completa["cedi"],
                                     urg, frl, info["usuario"])
                                )
                                cambios_audit.append({"fila_n": n, "divipola": div, "campos": cambios})
                                resultados.append({"fila": n, "divipola": div, "accion": "actualizada"})
                            else:
                                resultados.append({"fila": n, "divipola": div, "accion": "sin_cambios"})

                    if a_insertar:
                        execute_values(
                            cur,
                            """
                            INSERT INTO fmc.divipolas
                                (divipola, municipio, departamento, poblacion, ruta, cedi,
                                 leadtime_urg, leadtime_frl, creado_por, actualizado_por)
                            VALUES %s;
                            """,
                            a_insertar,
                            page_size=500,
                        )
                    if a_actualizar:
                        cols_d = ", ".join(f"{c} = v.{c}" for c in list(CAMPOS_DIVIPOLA) + ["leadtime_urg", "leadtime_frl"])
                        execute_values(
                            cur,
                            f"""
                            UPDATE fmc.divipolas d SET {cols_d},
                                actualizado_por = v.actualizado_por, actualizado_en = now()
                            FROM (VALUES %s) AS v(divipola, {', '.join(CAMPOS_DIVIPOLA)}, leadtime_urg, leadtime_frl, actualizado_por)
                            WHERE d.divipola = v.divipola;
                            """,
                            a_actualizar,
                            page_size=500,
                        )

                    resumen = {
                        "creadas": len(a_insertar),
                        "actualizadas": len(a_actualizar),
                        "sin_cambios": sum(1 for r in resultados if r["accion"] == "sin_cambios"),
                        "errores": len(errores),
                        "archivo": archivo.filename,
                    }
                    _registrar_auditoria(cur, "carga_masiva", "divipola", "", info,
                                         {"resumen": resumen, "cambios": cambios_audit[:2000]})
        except HTTPException:
            raise
        except Exception:
            logger.exception("[FMC] Error importando divipolas")
            raise HTTPException(status_code=503, detail="Error importando el archivo.")

    return {
        "mensaje": f"{len(resultados)} filas procesadas, {len(errores)} con error",
        "procesadas": resultados,
        "errores": errores,
    }


@router.get("/divipolas/plantilla")
async def divipolas_plantilla():
    wb = Workbook()
    ws = wb.active
    ws.title = "Divipolas"
    ws.append(CABECERAS_DIVIPOLAS)
    _estilo_encabezados(ws, CABECERAS_DIVIPOLAS)
    buffer = io.BytesIO()
    wb.save(buffer)
    buffer.seek(0)
    return Response(
        content=buffer.getvalue(),
        media_type=MEDIA_TYPE_XLSX,
        headers={
            "Content-Disposition": f"attachment; filename=plantilla_divipolas_fmc_{_hoy_colombia().strftime('%Y%m%d')}.xlsx",
            "Cache-Control": "no-cache, no-store, must-revalidate",
        },
    )


@router.get("/divipolas/exportar-excel")
async def divipolas_exportar_excel(usuario: str = Query(""), q: str = Query("")):
    _asegurar_schema_fmc()
    info = _resolver_usuario(usuario)
    _requiere(info, PERFILES_PROG, "exportar el catálogo de divipolas")
    where, params = "", []
    if q.strip():
        where = "WHERE (divipola ILIKE %s OR municipio ILIKE %s OR ruta ILIKE %s)"
        patron = f"%{q.strip()}%"
        params = [patron, patron, patron]
    try:
        with _conexion() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(f"SELECT * FROM fmc.divipolas {where} ORDER BY departamento, municipio;", params)
                filas = [dict(f) for f in cur.fetchall()]
    except Exception:
        logger.exception("[FMC] Error exportando divipolas")
        raise HTTPException(status_code=503, detail="Error exportando el catálogo.")

    wb = Workbook()
    ws = wb.active
    ws.title = "Divipolas"
    ws.append(CABECERAS_DIVIPOLAS)
    _estilo_encabezados(ws, CABECERAS_DIVIPOLAS)
    for f in filas:
        ws.append([
            f.get("divipola", ""), f.get("municipio", ""), f.get("departamento", ""),
            f.get("poblacion", ""), f.get("ruta", ""), f.get("cedi", ""),
            f.get("leadtime_urg") if f.get("leadtime_urg") is not None else "",
            f.get("leadtime_frl") if f.get("leadtime_frl") is not None else "",
        ])
    buffer = io.BytesIO()
    wb.save(buffer)
    buffer.seek(0)
    return Response(
        content=buffer.getvalue(),
        media_type=MEDIA_TYPE_XLSX,
        headers={
            "Content-Disposition": f"attachment; filename=divipolas_fmc_{_hoy_colombia().strftime('%Y%m%d')}.xlsx",
            "Cache-Control": "no-cache, no-store, must-revalidate",
        },
    )


# ── Detalle por cédula (ÚLTIMO: los literales de arriba ganan primero) ────────
@router.get("/{cedula}")
async def detalle(cedula: str, usuario: str = Query("")):
    """Paciente + su programación completa: `proximas` (asc) e `historial`
    (pasadas o canceladas, desc)."""
    _asegurar_schema_fmc()
    info = _resolver_usuario(usuario)
    _requiere(info, PERFILES_FMC, "ver pacientes FMC")

    ced = _validar_cedula(cedula)
    try:
        with _conexion() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    f"""
                    SELECT p.*,
                           NULLIF(z.municipio, '') AS municipio,
                           NULLIF(z.departamento, '') AS departamento,
                           NULLIF(z.poblacion, '') AS poblacion,
                           NULLIF(z.ruta, '') AS ruta,
                           NULLIF(z.cedi, '') AS cedi
                    FROM fmc.pacientes p {_SQL_ZONA}
                    WHERE p.cedula = %s;
                    """,
                    [ced],
                )
                paciente = cur.fetchone()
                if not paciente:
                    raise HTTPException(status_code=404, detail="Paciente no encontrado.")
                cur.execute(
                    """
                    SELECT * FROM fmc.programacion_entregas
                    WHERE cedula = %s AND fecha_entrega >= CURRENT_DATE AND estado <> 'CANCELADA'
                    ORDER BY fecha_entrega ASC;
                    """,
                    [ced],
                )
                proximas = [_serializar_prog(f) for f in cur.fetchall()]
                cur.execute(
                    """
                    SELECT * FROM fmc.programacion_entregas
                    WHERE cedula = %s AND (fecha_entrega < CURRENT_DATE OR estado = 'CANCELADA')
                    ORDER BY fecha_entrega DESC;
                    """,
                    [ced],
                )
                historial = [_serializar_prog(f) for f in cur.fetchall()]
        return {"paciente": _serializar_paciente(paciente), "proximas": proximas, "historial": historial}
    except HTTPException:
        raise
    except Exception:
        logger.exception("[FMC] Error consultando paciente %s", ced)
        raise HTTPException(status_code=503, detail="Error consultando el paciente.")
