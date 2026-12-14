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

from fastapi import APIRouter, Depends, File, Form, HTTPException, Query, UploadFile
from fastapi.responses import Response
from openpyxl import Workbook, load_workbook
from openpyxl.styles import Font, PatternFill
from psycopg2.extras import RealDictCursor
from pydantic import BaseModel

from bd.bd_fmc import (
    _asegurar_schema_fmc,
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

CAMPOS_PACIENTE = [
    "sede", "nombre", "direccion", "divipola", "departamento",
    "municipio", "poblacion", "ruta", "cedi", "celular",
]
ESTADOS_PROG = {"PROGRAMADA", "REPROGRAMADA", "ENTREGADA", "CANCELADA"}
MEDIA_TYPE_XLSX = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
CABECERAS_PACIENTES = [
    "SEDE", "NOMBRE", "CEDULA", "DIRECCION", "DIVIPOLA",
    "DEPARTAMENTO", "MUNICIPIO", "POBLACION", "RUTA", "CEDI", "CELULAR",
]
CABECERAS_PROGRAMACION = ["CEDULA", "FECHA ENTREGA (DD/MM/AAAA)", "NOTA"]

# Cédula colombiana: 5-15 dígitos (mismo criterio de cuentas_placa).
REGEX_CEDULA = re.compile(r"\d{5,15}")


# ── Helpers ───────────────────────────────────────────────────────────────────
def _sin_acentos(s) -> str:
    return unicodedata.normalize("NFKD", str(s or "")).encode("ascii", "ignore").decode()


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
    nombre: str
    sede: str = ""
    direccion: str = ""
    divipola: str = ""
    departamento: str = ""
    municipio: str = ""
    poblacion: str = ""
    ruta: str = ""
    cedi: str = ""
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
        condiciones.append("(p.cedula ILIKE %s OR p.nombre ILIKE %s)")
        patron = f"%{q.strip()}%"
        params += [patron, patron]
    for campo in ("sede", "cedi", "ruta"):
        valor = locals()[campo].strip()
        if valor:
            condiciones.append(f"p.{campo} ILIKE %s")
            params.append(f"%{valor}%")
    where = f"WHERE {' AND '.join(condiciones)}" if condiciones else ""

    try:
        with _conexion() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(f"SELECT COUNT(*) AS n FROM fmc.pacientes p {where}", params)
                total = cur.fetchone()["n"]
                cur.execute(
                    f"""
                    SELECT p.*, {_SQL_PROXIMAS}
                    FROM fmc.pacientes p {where}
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
    nombre = (req.nombre or "").strip().upper()
    if not nombre:
        raise HTTPException(status_code=422, detail="El nombre es obligatorio.")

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
                valores = {c: (getattr(req, c) or "").strip() for c in CAMPOS_PACIENTE}
                cur.execute(
                    """
                    INSERT INTO fmc.pacientes
                        (cedula, sede, nombre, direccion, divipola, departamento,
                         municipio, poblacion, ruta, cedi, celular, creado_por, actualizado_por)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING *;
                    """,
                    [cedula] + [valores[c] for c in CAMPOS_PACIENTE]
                    + [info["usuario"], info["usuario"]],
                )
                fila = dict(cur.fetchone())
                _registrar_auditoria(cur, "creacion", "paciente", cedula, info,
                                     {"snapshot": _serializar_paciente(fila)})
        return {"mensaje": "Paciente creado", "paciente": _serializar_paciente(fila)}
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
    nombre = (req.nombre or "").strip().upper()
    if not nombre:
        raise HTTPException(status_code=422, detail="El nombre es obligatorio.")

    try:
        with _conexion() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                actual = _obtener_paciente(cur, cedula, incluir_inactivos=True)
                if not actual:
                    raise HTTPException(status_code=404, detail="Paciente no encontrado.")
                nuevo = {c: (getattr(req, c) or "").strip() for c in CAMPOS_PACIENTE}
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
        return {"mensaje": "Paciente actualizado", "paciente": _serializar_paciente(fila)}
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

    def celda(fila, campo):
        idx = columnas.get(campo)
        return _celda_texto(fila[idx]) if idx is not None and idx < len(fila) else ""

    resultados, errores, vistos = [], [], set()
    try:
        with _conexion() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                for n, fila in enumerate(filas[1:], start=2):
                    if fila is None or all(v is None or str(v).strip() == "" for v in fila):
                        continue
                    try:
                        cedula = _validar_cedula(celda(fila, "cedula"))
                        if cedula in vistos:
                            raise HTTPException(422, detail=f"La cédula {cedula} aparece repetida en el archivo.")
                        nombre = celda(fila, "nombre").strip().upper()
                        if not nombre:
                            raise HTTPException(422, detail="El nombre es obligatorio.")
                        nuevo = {c: celda(fila, c).strip() for c in CAMPOS_PACIENTE}
                    except HTTPException as e:
                        errores.append({"fila": n, "cedula": celda(fila, "cedula"), "detalle": str(e.detail)})
                        continue
                    vistos.add(cedula)

                    actual = _obtener_paciente(cur, cedula, incluir_inactivos=True)
                    if actual is None:
                        cur.execute(
                            """
                            INSERT INTO fmc.pacientes
                                (cedula, sede, nombre, direccion, divipola, departamento,
                                 municipio, poblacion, ruta, cedi, celular, creado_por, actualizado_por)
                            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING *;
                            """,
                            [cedula] + [nuevo[c] for c in CAMPOS_PACIENTE]
                            + [info["usuario"], info["usuario"]],
                        )
                        _registrar_auditoria(cur, "creacion", "paciente", cedula, info,
                                             {"fila_n": n, "snapshot": _serializar_paciente(dict(cur.fetchone()))})
                        accion = "creado"
                    else:
                        cambios = _diff_campos({c: actual.get(c, "") or "" for c in CAMPOS_PACIENTE}, nuevo)
                        reactivado = not actual["activo"]
                        if cambios or reactivado:
                            sets = ", ".join(f"{c} = %s" for c in CAMPOS_PACIENTE)
                            cur.execute(
                                f"""
                                UPDATE fmc.pacientes SET {sets}, activo = TRUE,
                                    actualizado_por = %s, actualizado_en = now()
                                WHERE cedula = %s;
                                """,
                                [nuevo[c] for c in CAMPOS_PACIENTE] + [info["usuario"], cedula],
                            )
                            detalle = {"fila_n": n, "campos": cambios}
                            if reactivado:
                                detalle["reactivado"] = True
                            _registrar_auditoria(cur, "edicion", "paciente", cedula, info, detalle)
                            accion = "actualizado"
                        else:
                            accion = "sin_cambios"
                    resultados.append({"fila": n, "cedula": cedula, "accion": accion})

                resumen = {
                    "creados": sum(1 for r in resultados if r["accion"] == "creado"),
                    "actualizados": sum(1 for r in resultados if r["accion"] == "actualizado"),
                    "sin_cambios": sum(1 for r in resultados if r["accion"] == "sin_cambios"),
                    "errores": len(errores),
                    "archivo": archivo.filename,
                }
                if resultados:
                    _registrar_auditoria(cur, "carga_masiva", "paciente", "", info, {"resumen": resumen})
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
        condiciones.append("(p.cedula ILIKE %s OR p.nombre ILIKE %s)")
        patron = f"%{q.strip()}%"
        params += [patron, patron]
    for campo in ("sede", "cedi", "ruta"):
        valor = locals()[campo].strip()
        if valor:
            condiciones.append(f"p.{campo} ILIKE %s")
            params.append(f"%{valor}%")
    where = f"WHERE {' AND '.join(condiciones)}" if condiciones else ""

    try:
        with _conexion() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    f"""
                    SELECT p.*, {_SQL_PROXIMAS}
                    FROM fmc.pacientes p {where}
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
    columnas = CABECERAS_PACIENTES + ["PROXIMA ENTREGA 1", "PROXIMA ENTREGA 2", "PROXIMA ENTREGA 3"]
    ws.append(columnas)
    _estilo_encabezados(ws, columnas)
    claves = ["sede", "nombre", "cedula", "direccion", "divipola", "departamento",
              "municipio", "poblacion", "ruta", "cedi", "celular"]
    for f in filas:
        prox = f.get("proximas") or []
        ws.append([f.get(c, "") or "" for c in claves] + prox[:3] + [""] * max(0, 3 - len(prox)))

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
                    [cedula, fecha, estado, (req.nota or "").strip(), info["usuario"], info["usuario"]],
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
                    nuevo["nota"] = req.nota.strip()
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

    resultados, errores, vistos = [], [], set()
    try:
        with _conexion() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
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
                        nota = celda(fila, col_nota).strip()
                    except HTTPException as e:
                        errores.append({"fila": n, "cedula": celda(fila, col_ced), "detalle": str(e.detail)})
                        continue
                    vistos.add(clave)

                    if not _obtener_paciente(cur, cedula, incluir_inactivos=True):
                        errores.append({"fila": n, "cedula": cedula,
                                        "detalle": "No existe un paciente con esa cédula."})
                        continue
                    cur.execute(
                        """
                        INSERT INTO fmc.programacion_entregas (cedula, fecha_entrega, nota, creado_por, actualizado_por)
                        VALUES (%s, %s, %s, %s, %s)
                        ON CONFLICT (cedula, fecha_entrega)
                        DO UPDATE SET nota = EXCLUDED.nota,
                                      actualizado_por = EXCLUDED.actualizado_por,
                                      actualizado_en = now()
                        RETURNING (xmax = 0) AS creado, *;
                        """,
                        [cedula, fecha, nota, info["usuario"], info["usuario"]],
                    )
                    fila_db = dict(cur.fetchone())
                    creado = fila_db.pop("creado")
                    _registrar_auditoria(
                        cur, "creacion" if creado else "edicion",
                        "programacion", cedula, info,
                        {"fila_n": n, "snapshot": _serializar_prog(fila_db)},
                    )
                    resultados.append({"fila": n, "cedula": cedula, "fecha": fecha.isoformat(),
                                       "accion": "creada" if creado else "actualizada"})
                resumen = {
                    "creadas": sum(1 for r in resultados if r["accion"] == "creada"),
                    "actualizadas": sum(1 for r in resultados if r["accion"] == "actualizada"),
                    "errores": len(errores),
                    "archivo": archivo.filename,
                }
                if resultados:
                    _registrar_auditoria(cur, "carga_masiva", "programacion", "", info, {"resumen": resumen})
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
        condiciones.append("cedula = %s")
        params.append(ced)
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
                paciente = _obtener_paciente(cur, ced, incluir_inactivos=True)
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
