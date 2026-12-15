# archivo: rutas/fmc_planeacion.py
"""
Módulo «FMC Planeación de Entregas» (2026-12-15) — tablero mensual para que el
equipo Integra equilibre la carga de entregas por día y por CEDI:

  - ``GET  /fmc/planeacion/tablero``   — días del mes con conteos por CEDI y el
    detalle de pacientes (con su RUTA, que vive en fmc.divipolas).
  - ``GET/PUT /fmc/planeacion/topes``  — tope de pacientes/día por CEDI
    (advertencia, NO bloqueo: la decisión sigue siendo de la persona).
  - ``POST /fmc/planeacion/mover``     — mueve UNA entrega a otro día (drag &
    drop del tablero). Auditoría ``edicion`` con origen ``planeacion``.
  - ``POST /fmc/planeacion/generar-mes`` — crea las entregas del mes siguiente
    (mismo día del mes; domingo/festivo → siguiente día despachable) con
    dry-run previo (``aplicar=False``).

Regla de negocio (decisión del usuario 2026-12-15): los SÁBADOS SÍ se despachan
— solo domingos y festivos colombianos corren la fecha. Si eso cambia algún día,
se toca ÚNICAMENTE ``_es_despachable``.

Router PROPIO (no vive en fmc_pacientes.py) para no pelear con el catch-all
``GET /{cedula}`` de ese archivo. La semilla inicial del mes (Excel cédula +
fecha DD/MM/AAAA) la trae el endpoint existente ``POST /fmc/pacientes/
programacion/importar-excel`` — aquí no se duplica.

Permisos: SOLO equipo Integra (``PERFILES_PROG``); CLIENTE_FMC recibe 403.
Identidad siempre del JWT (``_actor_desde_token`` → ContextVar de otros_costos).
"""

import calendar
import logging
import re
from datetime import date, timedelta

from psycopg2.extras import RealDictCursor, execute_values

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel

from bd.bd_fmc import _asegurar_schema_fmc, _conexion, _diff_campos, _registrar_auditoria
from rutas.otros_costos import _actor_desde_token, _hoy_colombia, _requiere, _resolver_usuario
from rutas.fmc_pacientes import (
    PERFILES_PROG,
    _limpiar_texto,
    _parsear_fecha,
    _serializar_prog,
)
from rutas.indicadores_cliente import _festivos_colombia

logger = logging.getLogger(__name__)

router = APIRouter(
    prefix="/fmc/planeacion",
    tags=["FMC Planeación"],
    dependencies=[Depends(_actor_desde_token)],
)

_REGEX_MES = re.compile(r"(\d{4})-(\d{2})")
SIN_CEDI = "SIN CEDI"

# Los CEDIs se muestran POR NOMBRE (decisión del usuario 2026-12-15): el
# catálogo fmc.divipolas puede traer el código COxx o ya el nombre.
_CODIGO_A_CEDI = {
    "CO04": "BARRANQUILLA", "CO05": "CALI", "CO06": "BUCARAMANGA",
    "CO07": "FUNZA", "CO09": "MEDELLIN",
}


def _nombre_cedi(v) -> str:
    s = str(v or "").strip().upper()
    return _CODIGO_A_CEDI.get(s, s) or SIN_CEDI


# ── Helpers de fechas (puros, testables) ──────────────────────────────────────
def _es_despachable(d: date, festivos: set) -> bool:
    """¿Se puede despachar ese día? Domingos y festivos NO; SÁBADOS SÍ
    (decisión del usuario 2026-12-15 — cambiar aquí si la regla cambia)."""
    return d.weekday() != 6 and d not in festivos


def _siguiente_dia_despachable(d: date, festivos: set) -> date:
    while not _es_despachable(d, festivos):
        d += timedelta(days=1)
    return d


def _fecha_siguiente_mes(fecha_base: date, festivos: set) -> tuple[date, str | None]:
    """Fecha del mes siguiente para una entrega (regla base «mismo día del
    mes»). Devuelve (fecha, motivo | None) — el motivo alimenta el dry-run:

      - día recortado: 31/ene → 28/feb (el mes destino no tiene ese día);
      - corrido: cayó domingo o festivo → siguiente día despachable (puede
        cruzar de mes: 28/feb domingo → 01/mar).
    """
    anio, mes = (fecha_base.year + 1, 1) if fecha_base.month == 12 else (fecha_base.year, fecha_base.month + 1)
    dia = min(fecha_base.day, calendar.monthrange(anio, mes)[1])
    destino = date(anio, mes, dia)

    motivo = None
    if dia != fecha_base.day:
        motivo = f"{fecha_base.day}/{fecha_base.month:02d} → {dia}/{mes:02d} (recorte fin de mes)"
    if not _es_despachable(destino, festivos):
        nueva = _siguiente_dia_despachable(destino, festivos)
        detalle = "domingo" if destino.weekday() == 6 else "festivo"
        motivo = (motivo + f" cayó {detalle} → " if motivo else f"Cayó {detalle} → ") + nueva.strftime("%d/%m/%Y")
        destino = nueva
    return destino, motivo


def _festivos_rango(anio_ini: int, anio_fin: int) -> set:
    """Festivos de todos los años del rango (cacheado por _festivos_colombia)."""
    return {f for a in range(min(anio_ini, anio_fin), max(anio_ini, anio_fin) + 1)
            for f in _festivos_colombia(a)}


def _parsear_mes(valor: str, campo: str = "El mes") -> tuple[date, int, int]:
    """'YYYY-MM' → (primer día del mes, año, mes). 422 si malformado."""
    m = _REGEX_MES.fullmatch(str(valor or "").strip())
    if not m:
        raise HTTPException(status_code=422, detail=f"{campo} '{valor}' inválido: use el formato AAAA-MM.")
    anio, mes = int(m.group(1)), int(m.group(2))
    if not 1 <= mes <= 12:
        raise HTTPException(status_code=422, detail=f"{campo} '{valor}' inválido: el mes debe estar entre 01 y 12.")
    return date(anio, mes, 1), anio, mes


def _mes_siguiente(ini: date) -> date:
    return date(ini.year + 1, 1, 1) if ini.month == 12 else date(ini.year, ini.month + 1, 1)


# ── Modelos ───────────────────────────────────────────────────────────────────
class MoverRequest(BaseModel):
    usuario: str = ""   # legacy tests; en producción se ignora (actor del JWT)
    id: int
    fecha_nueva: str


class TopeRequest(BaseModel):
    usuario: str = ""
    cedi: str
    tope: int


class GenerarMesRequest(BaseModel):
    usuario: str = ""
    mes_base: str               # AAAA-MM del mes que ya está programado
    aplicar: bool = False       # False = dry-run (no toca la BD)
    nota: str = ""


# ── Tablero ───────────────────────────────────────────────────────────────────
@router.get("/tablero")
async def tablero(
    usuario: str = Query(""),
    mes: str = Query("", description="AAAA-MM (vacío = mes actual)"),
    cedi: str = Query("", description="Vacío = TODOS los CEDIs"),
):
    """Mes completo con conteos por día/CEDI y el detalle de pacientes (con
    ruta y CEDI desde el catálogo). Alimenta gráficos + calendario + avisos de
    tope del drag en UNA sola consulta."""
    _asegurar_schema_fmc()
    info = _resolver_usuario(usuario)
    _requiere(info, PERFILES_PROG, "ver la planeación de entregas")

    if mes:
        ini, anio, mes_n = _parsear_mes(mes, "El mes")
    else:
        hoy = _hoy_colombia().date()
        ini, anio, mes_n = hoy.replace(day=1), hoy.year, hoy.month
    fin = _mes_siguiente(ini) - timedelta(days=1)
    festivos_mes = sorted(f for f in _festivos_rango(anio, anio) if ini <= f <= fin)

    try:
        with _conexion() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                sql = """
                    SELECT e.id, e.cedula, p.nombre, e.fecha_entrega, e.estado, e.nota,
                           z.ruta, COALESCE(NULLIF(z.cedi, ''), %s) AS cedi
                    FROM fmc.programacion_entregas e
                    JOIN fmc.pacientes p ON p.cedula = e.cedula
                    LEFT JOIN fmc.divipolas z ON z.divipola = p.divipola
                    WHERE e.fecha_entrega >= %s AND e.fecha_entrega <= %s
                      AND e.estado <> 'CANCELADA'
                """
                params: list = [SIN_CEDI, ini, fin]
                if cedi.strip():
                    sql += " AND COALESCE(NULLIF(z.cedi, ''), %s) = %s"
                    params += [SIN_CEDI, cedi.strip().upper()]
                sql += " ORDER BY e.fecha_entrega, p.nombre;"
                cur.execute(sql, params)
                filas = cur.fetchall()
                cur.execute("SELECT cedi, tope FROM fmc.topes_cedi;")
                topes = {t["cedi"]: t["tope"] for t in cur.fetchall()}

        por_fecha: dict = {}
        cedis_vistos: set = set()
        for f in filas:
            d = f["fecha_entrega"].isoformat()
            por_fecha.setdefault(d, []).append({
                "id": f["id"], "cedula": f["cedula"], "nombre": f["nombre"] or "",
                "ruta": f["ruta"] or "", "cedi": f["cedi"], "estado": f["estado"], "nota": f["nota"] or "",
            })
            cedis_vistos.add(f["cedi"])

        festivos_set = set(festivos_mes)
        dias, total_mes = [], 0
        d = ini
        while d <= fin:
            pacientes = por_fecha.get(d.isoformat(), [])
            por_cedi: dict = {}
            for p in pacientes:
                por_cedi[p["cedi"]] = por_cedi.get(p["cedi"], 0) + 1
            dias.append({
                "fecha": d.isoformat(),
                "dia_semana": d.weekday(),          # 0=lunes … 6=domingo
                "festivo": d in festivos_set,
                "domingo": d.weekday() == 6,
                "total": len(pacientes),
                "por_cedi": por_cedi,
                "pacientes": pacientes,
            })
            total_mes += len(pacientes)
            d += timedelta(days=1)

        return {
            "mes": f"{anio:04d}-{mes_n:02d}",
            "cedi_filtro": cedi.strip().upper(),
            "cedis": sorted(cedis_vistos),
            "topes": topes,
            "festivos": [f.isoformat() for f in festivos_mes],
            "total_mes": total_mes,
            "dias": dias,
        }
    except HTTPException:
        raise
    except Exception:
        logger.exception("[FMC-Planeación] Error armando el tablero de %s", mes)
        raise HTTPException(status_code=503, detail="Error armando el tablero del mes.")


# ── Topes por CEDI ────────────────────────────────────────────────────────────
@router.get("/topes")
async def topes_listar(usuario: str = Query("")):
    _asegurar_schema_fmc()
    info = _resolver_usuario(usuario)
    _requiere(info, PERFILES_PROG, "ver los topes por CEDI")
    try:
        with _conexion() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("SELECT * FROM fmc.topes_cedi ORDER BY cedi;")
                items = [
                    {"cedi": t["cedi"], "tope": t["tope"],
                     "actualizado_por": t["actualizado_por"],
                     "actualizado_en": t["actualizado_en"].isoformat() if hasattr(t["actualizado_en"], "isoformat") else t["actualizado_en"]}
                    for t in cur.fetchall()
                ]
        return {"items": items}
    except Exception:
        logger.exception("[FMC-Planeación] Error listando topes")
        raise HTTPException(status_code=503, detail="Error consultando los topes.")


@router.put("/topes")
async def tope_guardar(req: TopeRequest):
    _asegurar_schema_fmc()
    info = _resolver_usuario(req.usuario)
    _requiere(info, PERFILES_PROG, "editar los topes por CEDI")

    cedi = _limpiar_texto(req.cedi).upper()
    if not cedi:
        raise HTTPException(status_code=422, detail="El CEDI es obligatorio.")
    if req.tope < 0:
        raise HTTPException(status_code=422, detail="El tope no puede ser negativo (0 = sin tope).")

    try:
        with _conexion() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("SELECT * FROM fmc.topes_cedi WHERE cedi = %s;", [cedi])
                anterior = cur.fetchone()
                cur.execute(
                    """
                    INSERT INTO fmc.topes_cedi (cedi, tope, actualizado_por, actualizado_en)
                    VALUES (%s, %s, %s, now())
                    ON CONFLICT (cedi) DO UPDATE
                        SET tope = EXCLUDED.tope,
                            actualizado_por = EXCLUDED.actualizado_por,
                            actualizado_en = now()
                    RETURNING *;
                    """,
                    [cedi, req.tope, info["usuario"]],
                )
                fila = dict(cur.fetchone())
                _registrar_auditoria(cur, "edicion", "programacion", "", info, {
                    "origen": "topes",
                    "campos": [{"campo": "tope",
                                "valor_anterior": anterior["tope"] if anterior else None,
                                "valor_nuevo": req.tope}],
                    "cedi": cedi,
                })
        return {"mensaje": f"Tope de {cedi} fijado en {req.tope}",
                "tope": {"cedi": fila["cedi"], "tope": fila["tope"],
                         "actualizado_por": fila["actualizado_por"],
                         "actualizado_en": fila["actualizado_en"].isoformat()}}
    except HTTPException:
        raise
    except Exception:
        logger.exception("[FMC-Planeación] Error guardando tope de %s", cedi)
        raise HTTPException(status_code=503, detail="Error guardando el tope.")


# ── Mover una entrega (drag & drop) ───────────────────────────────────────────
@router.post("/mover")
async def mover(req: MoverRequest):
    """Mueve una entrega a otro día. La misma lógica de ``/programacion/editar``
    (colisión 409, estado → REPROGRAMADA, auditoría con diff) MÁS la validación
    del tope del CEDI destino como ADVERTENCIA en la respuesta (nunca bloqueo)."""
    _asegurar_schema_fmc()
    info = _resolver_usuario(req.usuario)
    _requiere(info, PERFILES_PROG, "mover entregas en la planeación")

    fecha_nueva = _parsear_fecha(req.fecha_nueva, "La fecha nueva")

    try:
        with _conexion() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("SELECT * FROM fmc.programacion_entregas WHERE id = %s;", [req.id])
                actual = cur.fetchone()
                if not actual:
                    raise HTTPException(status_code=404, detail="Fecha de entrega no encontrada.")
                if fecha_nueva == actual["fecha_entrega"]:
                    return {"mensaje": "Sin cambios: la entrega ya está en esa fecha.",
                            "programacion": _serializar_prog(dict(actual))}

                # Colisión: el paciente ya tiene otra entrega ese día.
                cur.execute(
                    "SELECT 1 FROM fmc.programacion_entregas WHERE cedula = %s AND fecha_entrega = %s AND id <> %s;",
                    [actual["cedula"], fecha_nueva, req.id],
                )
                if cur.fetchone():
                    raise HTTPException(
                        status_code=409,
                        detail=f"El paciente ya tiene otra entrega el {fecha_nueva.isoformat()}: "
                               "edite esa o elimine una de las dos.",
                    )

                nota_mov = (f"Movido en planeación: {actual['fecha_entrega'].strftime('%d/%m')} → "
                            f"{fecha_nueva.strftime('%d/%m')}. {_limpiar_texto(actual['nota'])}").strip()
                nuevo_estado = "REPROGRAMADA" if actual["estado"] != "ENTREGADA" else actual["estado"]
                cur.execute(
                    """
                    UPDATE fmc.programacion_entregas
                    SET fecha_entrega = %s, estado = %s, nota = %s,
                        actualizado_por = %s, actualizado_en = now()
                    WHERE id = %s RETURNING *;
                    """,
                    [fecha_nueva, nuevo_estado, nota_mov, info["usuario"], req.id],
                )
                fila = dict(cur.fetchone())
                cambios = _diff_campos(
                    {k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in dict(actual).items()},
                    {k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in fila.items()},
                )
                _registrar_auditoria(cur, "edicion", "programacion", actual["cedula"], info,
                                     {"origen": "planeacion", "campos": cambios, "programacion_id": req.id})

                # Advertencia de tope (post-movimiento, mismo CEDI del paciente).
                advertencia = _advertencia_tope(cur, actual["cedula"], fecha_nueva)
        return {"mensaje": f"Entrega movida al {fecha_nueva.isoformat()}",
                "programacion": _serializar_prog(fila),
                **({"advertencia": advertencia} if advertencia else {})}
    except HTTPException:
        raise
    except Exception:
        logger.exception("[FMC-Planeación] Error moviendo la entrega %s", req.id)
        raise HTTPException(status_code=503, detail="Error moviendo la entrega.")


def _advertencia_tope(cur, cedula: str, fecha: date) -> str | None:
    """Cuenta los pacientes del CEDI del paciente en la fecha y compara con el
    tope. None si no hay tope o no se supera."""
    cur.execute(
        """
        SELECT COALESCE(NULLIF(z.cedi, ''), %s) AS cedi
        FROM fmc.pacientes p
        LEFT JOIN fmc.divipolas z ON z.divipola = p.divipola
        WHERE p.cedula = %s;
        """,
        [SIN_CEDI, cedula],
    )
    fila = cur.fetchone()
    cedi = fila["cedi"] if fila else SIN_CEDI
    if cedi == SIN_CEDI:
        return None   # sin catálogo no hay tope que aplicar
    cur.execute("SELECT tope FROM fmc.topes_cedi WHERE cedi = %s;", [cedi])
    t = cur.fetchone()
    tope = t["tope"] if t else 0
    if tope <= 0:
        return None
    cur.execute(
        """
        SELECT COUNT(*) AS n
        FROM fmc.programacion_entregas e
        JOIN fmc.pacientes p ON p.cedula = e.cedula
        LEFT JOIN fmc.divipolas z ON z.divipola = p.divipola
        WHERE e.fecha_entrega = %s AND e.estado <> 'CANCELADA'
          AND COALESCE(NULLIF(z.cedi, ''), %s) = %s;
        """,
        [fecha, SIN_CEDI, cedi],
    )
    n = cur.fetchone()["n"]
    if n > tope:
        return (f"Atención: {_nombre_cedi(cedi)} queda con {n} pacientes el {fecha.isoformat()} "
                f"(tope {tope}). Considere mover pacientes a otro día.")
    return None


# ── Generación del mes siguiente ──────────────────────────────────────────────
@router.post("/generar-mes")
async def generar_mes(req: GenerarMesRequest):
    """Crea las entregas del mes siguiente a partir de las del ``mes_base``:
    mismo día del mes (recortado a fin de mes si hace falta) y, si cae domingo
    o festivo colombiano, se corre al siguiente día despachable (los sábados SÍ
    se despachan). ``aplicar=False`` = dry-run: muestra lo que haría sin tocar
    la BD. Nunca duplica (ON CONFLICT DO NOTHING)."""
    _asegurar_schema_fmc()
    info = _resolver_usuario(req.usuario)
    _requiere(info, PERFILES_PROG, "generar el mes de entregas siguiente")

    ini_base, anio_b, mes_b = _parsear_mes(req.mes_base, "El mes base")
    ini_nuevo = _mes_siguiente(ini_base)
    fin_nuevo = _mes_siguiente(ini_nuevo) + timedelta(days=5)   # margen 01-mar por recortes corridos
    festivos = _festivos_rango(anio_b, fin_nuevo.year)
    nota = _limpiar_texto(req.nota) or "Generado desde planeación"

    try:
        with _conexion() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT e.cedula, e.fecha_entrega, p.activo
                    FROM fmc.programacion_entregas e
                    JOIN fmc.pacientes p ON p.cedula = e.cedula
                    WHERE e.fecha_entrega >= %s AND e.fecha_entrega < %s
                      AND e.estado <> 'CANCELADA'
                    ORDER BY e.fecha_entrega, e.cedula;
                    """,
                    [ini_base, ini_nuevo],
                )
                base = cur.fetchall()
                # Fechas ya existentes en el rango destino (para omitir sin duplicar).
                cur.execute(
                    "SELECT cedula, fecha_entrega FROM fmc.programacion_entregas WHERE fecha_entrega >= %s AND fecha_entrega <= %s;",
                    [ini_nuevo, fin_nuevo],
                )
                existen = {(f["cedula"], f["fecha_entrega"]) for f in cur.fetchall()}

                a_crear, omitidas = [], []
                resumen = {"entregas_mes_base": len(base), "a_crear": 0,
                           "omitidas_existentes": 0, "omitidas_inactivos": 0,
                           "ajustadas_por_regla": 0}
                for f in base:
                    if not f["activo"]:
                        resumen["omitidas_inactivos"] += 1
                        continue
                    nueva, motivo = _fecha_siguiente_mes(f["fecha_entrega"], festivos)
                    if motivo:
                        resumen["ajustadas_por_regla"] += 1
                    if (f["cedula"], nueva) in existen:
                        resumen["omitidas_existentes"] += 1
                        omitidas.append({"cedula": f["cedula"], "fecha_actual": f["fecha_entrega"].isoformat(),
                                         "fecha_nueva": nueva.isoformat(), "motivo": "ya existe"})
                        continue
                    entrada = {"cedula": f["cedula"], "fecha_actual": f["fecha_entrega"].isoformat(),
                               "fecha_nueva": nueva.isoformat()}
                    if motivo:
                        entrada["motivo"] = motivo
                    a_crear.append((f["cedula"], nueva, entrada))
                resumen["a_crear"] = len(a_crear)

                if req.aplicar and a_crear:
                    # RETURNING solo trae las filas INSERTADAS (DO NOTHING no
                    # devuelve nada): contarlas es el número real de creadas.
                    filas_ret = execute_values(
                        cur,
                        """
                        INSERT INTO fmc.programacion_entregas
                            (cedula, fecha_entrega, nota, creado_por, actualizado_por)
                        VALUES %s
                        ON CONFLICT (cedula, fecha_entrega) DO NOTHING
                        RETURNING cedula;
                        """,
                        [(c, f, nota, info["usuario"], info["usuario"]) for c, f, _ in a_crear],
                        page_size=500,
                        fetch=True,
                    )
                    resumen["creadas"] = len(filas_ret)

                if req.aplicar:
                    _registrar_auditoria(cur, "carga_masiva", "programacion", "", info, {
                        "origen": "generar_mes",
                        "resumen": resumen,
                        "mes_base": f"{anio_b:04d}-{mes_b:02d}",
                        "filas": [e for _, _, e in a_crear[:2000]],
                    })

        return {
            "mes_base": f"{anio_b:04d}-{mes_b:02d}",
            "mes_nuevo": ini_nuevo.strftime("%Y-%m"),
            "aplicado": bool(req.aplicar),
            "resumen": resumen,
            "a_crear": [e for _, _, e in a_crear],
            "omitidas": omitidas,
        }
    except HTTPException:
        raise
    except Exception:
        logger.exception("[FMC-Planeación] Error generando el mes siguiente de %s", req.mes_base)
        raise HTTPException(status_code=503, detail="Error generando el mes siguiente.")
