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
    (mismo día del ANCLA — ver abajo; domingo/festivo → siguiente día
    despachable) con dry-run previo (``aplicar=False``).

Regla de negocio (decisión del usuario 2026-12-15): los SÁBADOS SÍ se despachan
— solo domingos y festivos colombianos corren la fecha. Si eso cambia algún día,
se toca ÚNICAMENTE ``_es_despachable``.

Ancla de día (2026-12-16, decisión del usuario): cada entrega guarda su día
"ideal" en ``dia_ancla`` — la generación lo PRESERVA (un 31 recortado a 30/abr
vuelve a intentar el 31/may) y el corrimiento por domingo/festivo NUNCA CRUZA
de mes (si cruzaría, retrocede al último día despachable del mes: el paciente
siempre vive dentro de su mes). Los movimientos manuales (/mover y
/mover-varios) RE-ESCRIBEN el ancla con el día destino: mover = nueva
intención. NULL (filas de semilla/autoasignación) = el día de la propia fecha.

Router PROPIO (no vive en fmc_pacientes.py) para no pelear con el catch-all
``GET /{cedula}`` de ese archivo. La semilla inicial del mes (Excel cédula +
fecha DD/MM/AAAA) la trae el endpoint existente ``POST /fmc/pacientes/
programacion/importar-excel`` — aquí no se duplica.

Permisos: lectura ``PERFILES_TABLERO`` (equipo Integra + CLIENTE_FMC como
VISUALIZADOR — 2026-12-16: ve tablero/topes/exporta, escrituras 403);
escritura ``PERFILES_EDICION`` (ADMIN/ANALISTA/COORDINADOR). Identidad siempre
del JWT (``_actor_desde_token`` → ContextVar de otros_costos).
"""

import calendar
import logging
import re
from datetime import date, timedelta
from typing import Optional

from psycopg2.extras import RealDictCursor, execute_values

from fastapi import APIRouter, Depends, File, HTTPException, Query, UploadFile
from pydantic import BaseModel

from bd.bd_fmc import _asegurar_schema_fmc, _conexion, _diff_campos, _registrar_auditoria
from rutas.otros_costos import _actor_desde_token, _hoy_colombia, _requiere, _resolver_usuario
from rutas.fmc_pacientes import (
    PERFILES_PROG,
    _importar_programacion_impl,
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


# (2026-12-16) Topes POR MES: los CEDIs se guardan por CÓDIGO canónico (el
# catálogo puede traer 'CO07' o 'FUNZA' — ambos deben chocar con la misma
# fila de topes, venga de donde venga).
_CEDI_A_CODIGO = {v: k for k, v in _CODIGO_A_CEDI.items()}


def _cedi_clave(v) -> str:
    s = str(v or "").strip().upper()
    return _CEDI_A_CODIGO.get(s, s)


def _topes_efectivos(cur, mes: str) -> dict:
    """Topes vigentes de un mes ``YYYY-MM``: la fila PROPIA del mes pisa a la
    GENERAL (``GEN``, heredada por cualquier mes sin tope propio — así los
    topes son modificables mes a mes sin re-cargarlos todos)."""
    cur.execute("SELECT cedi, mes, tope FROM fmc.topes_cedi;")
    base, propios = {}, {}
    for f in cur.fetchall():
        clave = _cedi_clave(f["cedi"])
        if f["mes"] == mes:
            propios[clave] = f["tope"]
        elif f["mes"] == "GEN":
            base[clave] = f["tope"]
    base.update(propios)
    return base


# La SEMILLA mensual (el Excel que nace los datos del mes) solo la suben
# ADMIN, ANALISTA y COORDINADOR (decisión del usuario 2026-12-16): el resto
# del equipo Integra edita fechas por el tablero, nunca re-cargando el archivo.
PERFILES_SEMILLA = {"ADMIN", "ANALISTA", "COORDINADOR"}

# (2026-12-16) OPERATIVO y CONTROL son VISUALIZADORES: ven el tablero y pueden
# exportar (el Excel se genera en el cliente), pero no generan ni mueven nada.
# COORDINADOR queda con el mismo alcance que ANALISTA.
PERFILES_EDICION = {"ADMIN", "ANALISTA", "COORDINADOR"}

# (2026-12-16) El CLIENTE_FMC entra al tablero como VISUALIZADOR: ve tablero/
# gráficos/topes y exporta, pero nada de escribir (PERFILES_EDICION lo corta
# con 403). Pasa por /Modulos con menú restringido al grupo FMC.
PERFILES_TABLERO = PERFILES_PROG | {"CLIENTE_FMC"}


# ── Helpers de fechas (puros, testables) ──────────────────────────────────────
def _es_despachable(d: date, festivos: set) -> bool:
    """¿Se puede despachar ese día? Domingos y festivos NO; SÁBADOS SÍ
    (decisión del usuario 2026-12-15 — cambiar aquí si la regla cambia)."""
    return d.weekday() != 6 and d not in festivos


def _siguiente_dia_despachable(d: date, festivos: set) -> date:
    while not _es_despachable(d, festivos):
        d += timedelta(days=1)
    return d


def _ultimo_despachable_mes(anio: int, mes: int, festivos: set) -> date:
    """Último día despachable DENTRO del mes, retrocediendo desde el fin de
    mes. La generación NUNCA cruza al mes siguiente (decisión del usuario
    2026-12-16: el paciente siempre vive dentro de su mes, aunque sea el
    último día hábil — el planeador lo acomoda a mano si hace falta)."""
    d = date(anio, mes, calendar.monthrange(anio, mes)[1])
    while d.day > 1 and not _es_despachable(d, festivos):
        d -= timedelta(days=1)
    return d


def _fecha_siguiente_mes(
    fecha_base: date, festivos: set, dia_ancla: int | None = None
) -> tuple[date, str | None]:
    """Fecha del mes siguiente para una entrega (regla base «mismo día del
    mes»). Devuelve (fecha, motivo | None) — el motivo alimenta el dry-run:

      - ``dia_ancla`` (2026-12-16): día "ideal" del paciente, INMUNE a los
        recortes — un 31 recortado a 30/abr vuelve a intentar el 31/may. Sin
        ancla (NULL) se usa el día de la propia fecha base;
      - día recortado: 31/ene → 28/feb (el mes destino no tiene ese día);
      - corrido: cayó domingo o festivo → siguiente día despachable SIEMPRE
        QUE NO CRUCE de mes; si cruzaría (fin de mes inhábil), retrocede al
        último día despachable del mes (28/feb domingo → 27/feb sábado).
    """
    ancla = dia_ancla or fecha_base.day
    anio, mes = (fecha_base.year + 1, 1) if fecha_base.month == 12 else (fecha_base.year, fecha_base.month + 1)
    dia = min(ancla, calendar.monthrange(anio, mes)[1])
    destino = date(anio, mes, dia)

    motivo = None
    if dia != ancla:
        motivo = f"{ancla}/{fecha_base.month:02d} → {dia}/{mes:02d} (recorte fin de mes)"
    if not _es_despachable(destino, festivos):
        detalle = "domingo" if destino.weekday() == 6 else "festivo"
        siguiente = _siguiente_dia_despachable(destino, festivos)
        if (siguiente.year, siguiente.month) == (anio, mes):
            # El corrido normal (p. ej. domingo 7 → lunes 8) no sale del mes.
            destino = siguiente
        else:
            # Correr cruzaría de mes: retrocede al último hábil del mes.
            destino = _ultimo_despachable_mes(anio, mes, festivos)
            motivo = (motivo + " cayó " if motivo else "Cayó ") + (
                f"{detalle} → {destino.strftime('%d/%m/%Y')} (último día hábil del mes)"
            )
            return destino, motivo
        motivo = (motivo + f" cayó {detalle} → " if motivo else f"Cayó {detalle} → ") + destino.strftime("%d/%m/%Y")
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


class MoverVariosRequest(BaseModel):
    """(2026-12-16) Mover en LOTE: arrastra la persona un chip y el sistema le
    pregunta CUÁNTOS pacientes mover — mueve esa cantidad del grupo elegido
    (RUTA y/o CIUDAD/municipio) del día origen al destino (orden alfabético)."""
    usuario: str = ""
    fecha_origen: str
    fecha_destino: str
    ruta: str = ""              # vacío (sin sin_ruta) = no filtra por ruta
    municipio: str = ""         # vacío (sin sin_municipio) = no filtra por ciudad
    sin_ruta: bool = False      # el grupo «SIN RUTA» (ruta vacía en catálogo)
    sin_municipio: bool = False # el grupo «SIN CIUDAD» (municipio vacío)
    cantidad: int


class TopeRequest(BaseModel):
    usuario: str = ""
    cedi: str
    tope: int
    # (2026-12-16) 'GEN' (default) = tope GENERAL heredado por todos los meses;
    # 'YYYY-MM' = tope propio de ese mes (pisa al general).
    mes: str = "GEN"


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
    ruta: str = Query("", description="Rutas separadas por coma (vacío = todas las del alcance CEDI)"),
):
    """Mes completo con conteos por día/CEDI y el detalle de pacientes (con
    ruta y CEDI desde el catálogo). Alimenta gráficos + calendario + avisos de
    tope del drag en UNA sola consulta. ``rutas`` de la respuesta = las rutas
    DISTINTAS del alcance CEDI (para el dropdown del filtro de rutas), sin
    importar el filtro de ruta aplicado."""
    _asegurar_schema_fmc()
    info = _resolver_usuario(usuario)
    _requiere(info, PERFILES_TABLERO, "ver la planeación de entregas")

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
                           p.sede, p.direccion, p.divipola, p.celular,
                           z.ruta, COALESCE(NULLIF(z.cedi, ''), %s) AS cedi,
                           COALESCE(NULLIF(z.municipio, ''), '') AS municipio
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
                # (2026-12-16) Topes EFECTIVOS de ESTE mes (propio del mes pisa
                # al general). Se exponen con la clave canónica (COxx) Y con el
                # valor crudo del catálogo, para que el frontend encuentre el
                # tope venga como venga el cedi en divipolas.
                topes_efectivos = _topes_efectivos(cur, f"{anio:04d}-{mes_n:02d}")
                topes = {c: topes_efectivos.get(_cedi_clave(c), 0) for c in {f["cedi"] for f in filas}}
                topes.update(topes_efectivos)

        # (2026-12-16) Filtro por ruta(s): el dropdown muestra las rutas del
        # ALCANCE CEDI (si FUNZA, solo rutas de FUNZA); el filtro acota días.
        rutas_disponibles = sorted({(f["ruta"] or "").strip() for f in filas if (f["ruta"] or "").strip()})
        rutas_filtro = {r.strip().upper() for r in (ruta or "").split(",") if r.strip()}
        if rutas_filtro:
            filas = [f for f in filas if (f["ruta"] or "").strip().upper() in rutas_filtro]

        por_fecha: dict = {}
        cedis_vistos: set = set()
        for f in filas:
            d = f["fecha_entrega"].isoformat()
            por_fecha.setdefault(d, []).append({
                "id": f["id"], "cedula": f["cedula"], "nombre": f["nombre"] or "",
                "sede": f.get("sede") or "", "direccion": f.get("direccion") or "",
                "divipola": f.get("divipola") or "", "celular": f.get("celular") or "",
                "ruta": f["ruta"] or "", "cedi": f["cedi"], "municipio": f.get("municipio") or "",
                "estado": f["estado"], "nota": f["nota"] or "",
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
            "rutas": rutas_disponibles,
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


# ── Topes por CEDI (por mes desde 2026-12-16: 'GEN' = general heredable) ──────
@router.get("/topes")
async def topes_listar(
    usuario: str = Query(""),
    mes: Optional[str] = Query(
        None, description="YYYY-MM: topes EFECTIVOS de ese mes (el propio pisa al general 'GEN')"
    ),
):
    _asegurar_schema_fmc()
    info = _resolver_usuario(usuario)
    _requiere(info, PERFILES_TABLERO, "ver los topes por CEDI")

    destino = None
    if mes:
        m = _REGEX_MES.fullmatch(mes.strip())
        if not m or not (1 <= int(m.group(2)) <= 12):
            raise HTTPException(status_code=422, detail="mes debe ser YYYY-MM (ej: 2027-01)")
        destino = mes.strip()

    try:
        with _conexion() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                if not destino:
                    # Sin mes: filas crudas (auditoría/inspección).
                    cur.execute("SELECT * FROM fmc.topes_cedi ORDER BY cedi, mes;")
                    items = [
                        {"cedi": t["cedi"], "mes": t["mes"], "tope": t["tope"],
                         "actualizado_por": t["actualizado_por"],
                         "actualizado_en": t["actualizado_en"].isoformat() if hasattr(t["actualizado_en"], "isoformat") else t["actualizado_en"]}
                        for t in cur.fetchall()
                    ]
                    return {"items": items}

                cur.execute(
                    "SELECT * FROM fmc.topes_cedi WHERE mes IN ('GEN', %s) ORDER BY cedi;",
                    [destino],
                )
                filas = cur.fetchall()
                por_clave: dict = {}   # clave canónica → {general?, propio?}
                for t in filas:
                    clave = _cedi_clave(t["cedi"])
                    entrada = por_clave.setdefault(clave, {})
                    entrada["propio" if t["mes"] == destino else "general"] = t
                items = []
                for clave in sorted(por_clave):
                    e = por_clave[clave]
                    propio, general = e.get("propio"), e.get("general")
                    vigente = propio or general
                    items.append({
                        "cedi": clave,
                        "tope": vigente["tope"],
                        # 'mes' = valor propio de este mes · 'general' = heredado
                        "fuente": "mes" if propio else ("general" if general else "ninguna"),
                        "tope_general": general["tope"] if general else None,
                        "mes": destino,
                        "actualizado_por": vigente["actualizado_por"],
                        "actualizado_en": vigente["actualizado_en"].isoformat()
                                          if hasattr(vigente["actualizado_en"], "isoformat") else vigente["actualizado_en"],
                    })
        return {"mes": destino, "items": items}
    except HTTPException:
        raise
    except Exception:
        logger.exception("[FMC-Planeación] Error listando topes")
        raise HTTPException(status_code=503, detail="Error consultando los topes.")


@router.put("/topes")
async def tope_guardar(req: TopeRequest):
    _asegurar_schema_fmc()
    info = _resolver_usuario(req.usuario)
    _requiere(info, PERFILES_EDICION, "editar los topes por CEDI")

    cedi = _cedi_clave(_limpiar_texto(req.cedi))
    if not cedi:
        raise HTTPException(status_code=422, detail="El CEDI es obligatorio.")
    if req.tope < 0:
        raise HTTPException(status_code=422, detail="El tope no puede ser negativo (0 = sin tope).")
    destino = req.mes.strip()
    if destino != "GEN" and not _REGEX_MES.fullmatch(destino):
        raise HTTPException(status_code=422, detail="mes debe ser 'GEN' o YYYY-MM (ej: 2027-01)")

    try:
        with _conexion() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    "SELECT * FROM fmc.topes_cedi WHERE cedi = %s AND mes = %s;",
                    [cedi, destino],
                )
                anterior = cur.fetchone()
                cur.execute(
                    """
                    INSERT INTO fmc.topes_cedi (cedi, mes, tope, actualizado_por, actualizado_en)
                    VALUES (%s, %s, %s, %s, now())
                    ON CONFLICT (cedi, mes) DO UPDATE
                        SET tope = EXCLUDED.tope,
                            actualizado_por = EXCLUDED.actualizado_por,
                            actualizado_en = now()
                    RETURNING *;
                    """,
                    [cedi, destino, req.tope, info["usuario"]],
                )
                fila = dict(cur.fetchone())
                _registrar_auditoria(cur, "edicion", "programacion", "", info, {
                    "origen": "topes",
                    "campos": [{"campo": "tope",
                                "valor_anterior": anterior["tope"] if anterior else None,
                                "valor_nuevo": req.tope}],
                    "cedi": cedi,
                    "mes": destino,
                })
        return {"mensaje": f"Tope de {_nombre_cedi(cedi)} para "
                           f"{'todos los meses' if destino == 'GEN' else destino} fijado en {req.tope}",
                "tope": {"cedi": fila["cedi"], "mes": fila["mes"], "tope": fila["tope"],
                         "actualizado_por": fila["actualizado_por"],
                         "actualizado_en": fila["actualizado_en"].isoformat()
                                           if hasattr(fila["actualizado_en"], "isoformat")
                                           else fila["actualizado_en"]}}
    except HTTPException:
        raise
    except Exception:
        logger.exception("[FMC-Planeación] Error guardando tope de %s", cedi)
        raise HTTPException(status_code=503, detail="Error guardando el tope.")


# ── Mover una entrega (drag & drop) ───────────────────────────────────────────
# ── Regla de alcance del movimiento (2026-12-17, decisión del usuario) ────────
# En la planeación solo se puede mover una entrega hasta 3 DÍAS DESPACHABLES de
# distancia de su fecha actual (del 5 al 9 ene-2027 son 4 días despachables →
# prohibido). Los DOMINGOS y FESTIVOS del rango NO cuentan (ajuste del mismo
# día: cruzar un domingo largo no consume alcance). Es un límite de equilibrio
# fino: mover lejos es re-planeación, no ajuste.
MAX_DIAS_MOVIMIENTO = 3


def _distancia_despachable(f_origen: date, f_destino: date, festivos: set) -> int:
    """Días DESPACHABLES entre las dos fechas caminando de a 1 día: cuenta cada
    paso que cae en un día despachable (sábados sí; domingos/festivos no),
    excluye el origen e incluye el destino. Puro, testable."""
    paso = 1 if f_destino >= f_origen else -1
    n, d = 0, f_origen
    while d != f_destino:
        d += timedelta(days=1) * paso
        if _es_despachable(d, festivos):
            n += 1
    return n


def _validar_distancia(f_actual: date, f_nueva: date) -> None:
    """422 si el movimiento supera MAX_DIAS_MOVIMIENTO días DESPACHABLES."""
    festivos = _festivos_rango(min(f_actual.year, f_nueva.year), max(f_actual.year, f_nueva.year))
    dias = _distancia_despachable(f_actual, f_nueva, festivos)
    if dias > MAX_DIAS_MOVIMIENTO:
        raise HTTPException(
            status_code=422,
            detail=f"Solo se puede mover hasta {MAX_DIAS_MOVIMIENTO} días de distancia "
                   f"(sin contar domingos ni festivos): "
                   f"del {f_actual.strftime('%d/%m')} al {f_nueva.strftime('%d/%m')} "
                   f"son {dias} días despachables.",
        )


@router.post("/mover")
async def mover(req: MoverRequest):
    """Mueve una entrega a otro día. La misma lógica de ``/programacion/editar``
    (colisión 409, estado → REPROGRAMADA, auditoría con diff) MÁS la validación
    del tope del CEDI destino como ADVERTENCIA en la respuesta (nunca bloqueo)."""
    _asegurar_schema_fmc()
    info = _resolver_usuario(req.usuario)
    _requiere(info, PERFILES_EDICION, "mover entregas en la planeación")

    fecha_nueva = _parsear_fecha(req.fecha_nueva, "La fecha nueva")

    try:
        with _conexion() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("SELECT * FROM fmc.programacion_entregas WHERE id = %s;", [req.id])
                actual = cur.fetchone()
                if not actual:
                    raise HTTPException(status_code=404, detail="Fecha de entrega no encontrada.")
                _validar_distancia(actual["fecha_entrega"], fecha_nueva)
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
                    SET fecha_entrega = %s, dia_ancla = %s, estado = %s, nota = %s,
                        actualizado_por = %s, actualizado_en = now()
                    WHERE id = %s RETURNING *;
                    """,
                    [fecha_nueva, fecha_nueva.day, nuevo_estado, nota_mov, info["usuario"], req.id],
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
    # (2026-12-16) Tope EFECTIVO del mes de la fecha (propio del mes o general).
    topes = _topes_efectivos(cur, f"{fecha.year:04d}-{fecha.month:02d}")
    tope = topes.get(_cedi_clave(cedi), 0)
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


# ── Mover en LOTE (drag & drop con cantidad) ─────────────────────────────────
@router.post("/mover-varios")
async def mover_varios(req: MoverVariosRequest):
    """(2026-12-16) Mueve VARIAS entregas de un día a otro en un solo gesto:
    la persona arrastra un chip, el sistema le pregunta cuántos pacientes
    enviar y se mueven esa cantidad de la MISMA RUTA del día origen (orden
    alfabético; excluye CANCELADAS y ENTREGADAS, y a quienes ya tienen entrega
    el día destino). Auditoría `edicion` POR PACIENTE (origen
    ``planeacion_lote``) para que el historial de cada cédula lo registre."""
    _asegurar_schema_fmc()
    info = _resolver_usuario(req.usuario)
    _requiere(info, PERFILES_EDICION, "mover entregas en lote en la planeación")

    f_origen = _parsear_fecha(req.fecha_origen, "La fecha origen")
    f_destino = _parsear_fecha(req.fecha_destino, "La fecha destino")
    _validar_distancia(f_origen, f_destino)
    if f_origen == f_destino:
        raise HTTPException(status_code=422, detail="Las fechas de origen y destino son la misma.")
    if req.cantidad < 1:
        raise HTTPException(status_code=422, detail="La cantidad a mover debe ser al menos 1.")
    ruta = _limpiar_texto(req.ruta)

    try:
        with _conexion() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                sql = """
                    SELECT e.id, e.cedula, p.nombre, e.estado, e.nota,
                           COALESCE(NULLIF(z.ruta, ''), '') AS ruta,
                           COALESCE(NULLIF(z.municipio, ''), '') AS municipio,
                           COALESCE(NULLIF(z.cedi, ''), %s) AS cedi
                    FROM fmc.programacion_entregas e
                    JOIN fmc.pacientes p ON p.cedula = e.cedula
                    LEFT JOIN fmc.divipolas z ON z.divipola = p.divipola
                    WHERE e.fecha_entrega = %s
                      AND e.estado NOT IN ('CANCELADA', 'ENTREGADA')
                """
                params: list = [SIN_CEDI, f_origen]
                if req.sin_ruta:
                    sql += " AND COALESCE(NULLIF(z.ruta, ''), '') = ''"
                elif ruta:
                    sql += " AND COALESCE(NULLIF(z.ruta, ''), '') = %s"
                    params.append(ruta)
                if req.sin_municipio:
                    sql += " AND COALESCE(NULLIF(z.municipio, ''), '') = ''"
                elif req.municipio:
                    sql += " AND COALESCE(NULLIF(z.municipio, ''), '') = %s"
                    params.append(_limpiar_texto(req.municipio))
                sql += " ORDER BY p.nombre;"
                cur.execute(sql, params)
                candidatos = cur.fetchall()

                if not candidatos:
                    grupo = ((f"la ciudad {req.municipio}" if req.municipio else "los pacientes sin ciudad")
                             if (req.municipio or req.sin_municipio)
                             else (f"la ruta {ruta}" if ruta else "los pacientes sin ruta" if req.sin_ruta
                                   else "ese día"))
                    return {"mensaje": f"No hay pacientes movibles el {f_origen.isoformat()} de {grupo}.",
                            "movidas": 0, "disponibles": 0, "omitidas_colision": 0,
                            "detalle": [], "advertencias": []}

                # Quienes ya tienen entrega el día destino no se tocan (409 lógico).
                cur.execute(
                    """
                    SELECT cedula FROM fmc.programacion_entregas
                    WHERE fecha_entrega = %s AND estado <> 'CANCELADA' AND cedula = ANY(%s);
                    """,
                    [f_destino, [c["cedula"] for c in candidatos]],
                )
                ocupadas = {f["cedula"] for f in cur.fetchall()}
                a_mover = [c for c in candidatos if c["cedula"] not in ocupadas][:req.cantidad]
                omitidas_colision = sum(1 for c in candidatos if c["cedula"] in ocupadas)

                for c in a_mover:
                    nota_mov = (f"Movido en planeación (lote): {f_origen.strftime('%d/%m')} → "
                                f"{f_destino.strftime('%d/%m')}. {_limpiar_texto(c['nota'])}").strip()
                    cur.execute(
                        """
                        UPDATE fmc.programacion_entregas
                        SET fecha_entrega = %s, dia_ancla = %s, estado = 'REPROGRAMADA', nota = %s,
                            actualizado_por = %s, actualizado_en = now()
                        WHERE id = %s;
                        """,
                        [f_destino, f_destino.day, nota_mov, info["usuario"], c["id"]],
                    )
                    _registrar_auditoria(cur, "edicion", "programacion", c["cedula"], info, {
                        "origen": "planeacion_lote",
                        "campos": [
                            {"campo": "fecha_entrega", "valor_anterior": f_origen.isoformat(),
                             "valor_nuevo": f_destino.isoformat()},
                            # (2026-12-16) Mover = nueva intención: el ancla
                            # pasa a ser el día destino.
                            {"campo": "dia_ancla", "valor_nuevo": f_destino.day},
                            {"campo": "estado", "valor_anterior": c["estado"],
                             "valor_nuevo": "REPROGRAMADA"},
                        ],
                        "programacion_id": c["id"],
                    })

                # Advertencias de tope por CEDI en el día destino (no bloquean).
                cur.execute(
                    """
                    SELECT COALESCE(NULLIF(z.cedi, ''), %s) AS cedi, COUNT(*) AS n
                    FROM fmc.programacion_entregas e
                    JOIN fmc.pacientes p ON p.cedula = e.cedula
                    LEFT JOIN fmc.divipolas z ON z.divipola = p.divipola
                    WHERE e.fecha_entrega = %s AND e.estado <> 'CANCELADA'
                    GROUP BY 1;
                    """,
                    [SIN_CEDI, f_destino],
                )
                conteos = cur.fetchall()
                # (2026-12-16) Topes EFECTIVOS del mes del día destino.
                topes = _topes_efectivos(cur, f"{f_destino.year:04d}-{f_destino.month:02d}")
                advertencias = [
                    f"Atención: {_nombre_cedi(cedi)} queda con {n} pacientes el "
                    f"{f_destino.isoformat()} (tope {topes[_cedi_clave(cedi)]}). Considere mover menos."
                    for cedi, n in [(f["cedi"], f["n"]) for f in conteos]
                    if topes.get(_cedi_clave(cedi), 0) > 0 and n > topes[_cedi_clave(cedi)]
                ]
        return {
            "mensaje": f"{len(a_mover)} entrega{'s' if len(a_mover) != 1 else ''} movida"
                       f"{'s' if len(a_mover) != 1 else ''} al {f_destino.isoformat()}",
            "movidas": len(a_mover),
            "disponibles": len(candidatos),
            "omitidas_colision": omitidas_colision,
            "detalle": [{"cedula": c["cedula"], "nombre": c["nombre"], "ruta": c["ruta"]}
                        for c in a_mover[:200]],
            "advertencias": advertencias,
        }
    except HTTPException:
        raise
    except Exception:
        logger.exception("[FMC-Planeación] Error moviendo lote %s → %s", req.fecha_origen, req.fecha_destino)
        raise HTTPException(status_code=503, detail="Error moviendo el lote de entregas.")


# ── Semilla mensual (solo ADMIN/ANALISTA) ────────────────────────────────────
@router.post("/importar-semilla")
async def importar_semilla(archivo: UploadFile = File(...), usuario: str = Query("")):
    """(2026-12-16) La semilla del mes (Excel CEDULA + FECHA ENTREGA DD/MM/AAAA
    + NOTA opcional) solo la suben **ADMIN y ANALISTA**: es la carga que NACE
    los datos del mes; el equilibrio fino se hace arrastrando en el tablero,
    nunca re-cargando el archivo. Misma lógica todo-o-nada del importador de
    programación (``_importar_programacion_impl``), auditada con
    ``origen: "semilla"`` para poder avisar re-cargas."""
    _asegurar_schema_fmc()
    info = _resolver_usuario(usuario)
    _requiere(info, PERFILES_SEMILLA, "importar la semilla del mes")
    return _importar_programacion_impl(await archivo.read(), archivo.filename or "", info, origen="semilla")


@router.get("/ultima-semilla")
async def ultima_semilla(usuario: str = Query("")):
    """La última semilla cargada (fecha + quién) — el frontend la usa para
    avisar «ya se subió una el X» antes de dejar subir otra."""
    _asegurar_schema_fmc()
    info = _resolver_usuario(usuario)
    _requiere(info, PERFILES_SEMILLA, "ver la última semilla")
    try:
        with _conexion() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT fecha, actor_usuario, actor_nombre, detalle->'resumen'->>'archivo' AS archivo
                    FROM fmc.auditoria
                    WHERE entidad = 'programacion' AND accion = 'carga_masiva'
                      AND detalle->>'origen' = 'semilla'
                    ORDER BY fecha DESC LIMIT 1;
                    """,
                )
                f = cur.fetchone()
        if not f:
            return {"encontrada": False}
        return {
            "encontrada": True,
            "fecha": f["fecha"].isoformat() if hasattr(f["fecha"], "isoformat") else f["fecha"],
            "actor": f["actor_nombre"] or f["actor_usuario"],
            "archivo": f["archivo"] or "",
        }
    except Exception:
        logger.exception("[FMC-Planeación] Error consultando la última semilla")
        raise HTTPException(status_code=503, detail="Error consultando la última semilla.")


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
    _requiere(info, PERFILES_EDICION, "generar el mes de entregas siguiente")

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
                    SELECT e.cedula, e.fecha_entrega, e.dia_ancla, p.activo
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
                    # (2026-12-16) El ancla viaja: sin ella se usa el día de la
                    # propia fecha (filas de semilla/autoasignación) — así un 31
                    # recortado a 30/abr vuelve a intentar el 31/may.
                    ancla = f.get("dia_ancla") or f["fecha_entrega"].day
                    nueva, motivo = _fecha_siguiente_mes(f["fecha_entrega"], festivos, dia_ancla=ancla)
                    if motivo:
                        resumen["ajustadas_por_regla"] += 1
                    if (f["cedula"], nueva) in existen:
                        resumen["omitidas_existentes"] += 1
                        omitidas.append({"cedula": f["cedula"], "fecha_actual": f["fecha_entrega"].isoformat(),
                                         "fecha_nueva": nueva.isoformat(), "motivo": "ya existe"})
                        continue
                    entrada = {"cedula": f["cedula"], "fecha_actual": f["fecha_entrega"].isoformat(),
                               "fecha_nueva": nueva.isoformat(), "dia_ancla": ancla}
                    if motivo:
                        entrada["motivo"] = motivo
                    a_crear.append((f["cedula"], nueva, ancla, entrada))
                resumen["a_crear"] = len(a_crear)

                if req.aplicar and a_crear:
                    # RETURNING solo trae las filas INSERTADAS (DO NOTHING no
                    # devuelve nada): contarlas es el número real de creadas.
                    filas_ret = execute_values(
                        cur,
                        """
                        INSERT INTO fmc.programacion_entregas
                            (cedula, fecha_entrega, dia_ancla, nota, creado_por, actualizado_por)
                        VALUES %s
                        ON CONFLICT (cedula, fecha_entrega) DO NOTHING
                        RETURNING cedula;
                        """,
                        [(c, f, ancla, nota, info["usuario"], info["usuario"]) for c, f, ancla, _ in a_crear],
                        page_size=500,
                        fetch=True,
                    )
                    resumen["creadas"] = len(filas_ret)

                if req.aplicar:
                    _registrar_auditoria(cur, "carga_masiva", "programacion", "", info, {
                        "origen": "generar_mes",
                        "resumen": resumen,
                        "mes_base": f"{anio_b:04d}-{mes_b:02d}",
                        "filas": [e for _, _, _, e in a_crear[:2000]],
                    })

        return {
            "mes_base": f"{anio_b:04d}-{mes_b:02d}",
            "mes_nuevo": ini_nuevo.strftime("%Y-%m"),
            "aplicado": bool(req.aplicar),
            "resumen": resumen,
            "a_crear": [e for _, _, _, e in a_crear],
            "omitidas": omitidas,
        }
    except HTTPException:
        raise
    except Exception:
        logger.exception("[FMC-Planeación] Error generando el mes siguiente de %s", req.mes_base)
        raise HTTPException(status_code=503, detail="Error generando el mes siguiente.")
