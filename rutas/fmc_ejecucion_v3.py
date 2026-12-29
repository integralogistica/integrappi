# archivo: rutas/fmc_ejecucion_v3.py
"""
Módulo «FMC Ejecución V3» (2026-12-28) — compara los pedidos V3 (TMS/Siscore,
espejados en ``fmc.v3_pedidos``) contra la PLANEACIÓN VIGENTE de entregas
(``fmc.programacion_entregas`` vía ``fmc.divipolas.ruta``).

Idea del usuario: si un pedido tiene fecha preferente el 18-nov pero la
planeación dice que su RUTA se sirve el 17-nov, ese pedido está FUERA de la
ruta lógica (Δ +1 día). Este módulo clasifica CADA pedido:

    EN_RUTA               fecha preferente ∈ fechas planeadas de su ruta (mes)
    FUERA_DE_RUTA_LOGICA  no coincide → Δ días vs la fecha planeada más cercana
    SIN_RUTA_MAPEADA      su divipola no existe en fmc.divipolas (o sin ruta)
    SIN_PLANEACION        ruta mapeada pero sin fechas planeadas ese mes
    SIN_FECHA_PREFERENTE  fecha del TMS ilegible al momento de la carga

Regla de diseño (ver plan): los estados NO se guardan — se calculan en CADA
consulta contra la planeación vigente, porque el tablero cambia por drag &
 drop y el análisis siempre debe reflejar la planeación actual.

Endpoints:
  GET /fmc/ejecucion-v3/cargas   — lotes acumulados (selector del dashboard)
  GET /fmc/ejecucion-v3/pedidos  — tabla clasificada con filtros y paginación
  GET /fmc/ejecucion-v3/resumen  — KPIs, por CEDI, top rutas, deltas, evolución

El mes de comparación de cada pedido es el de SU fecha preferente (no el del
filtro): un pedido del 1-nov nunca se compara contra fechas de diciembre.

Permisos: PERFILES_LECTURA (equipo Integra; sin CLIENTE_FMC — expone datos
operativos del TMS de todos los CEDIs). Identidad del JWT como el resto de FMC.
"""

import logging
import re
from datetime import date, timedelta

from psycopg2.extras import RealDictCursor

from fastapi import APIRouter, Depends, HTTPException, Query

from bd.bd_fmc import _asegurar_schema_fmc, _conexion
from Funciones.v3_pg import _normalizar_divipola
from rutas.otros_costos import _actor_desde_token, _hoy_colombia, _requiere, _resolver_usuario

logger = logging.getLogger(__name__)

router = APIRouter(
    prefix="/fmc/ejecucion-v3",
    tags=["FMC Ejecución V3"],
    dependencies=[Depends(_actor_desde_token)],
)

PERFILES_LECTURA = {"ADMIN", "OPERATIVO", "CONTROL", "COORDINADOR", "ANALISTA"}

_REGEX_MES = re.compile(r"^(\d{4})-(\d{2})$")

# (2026-12-29, regla del usuario) Rutas que salen VARIAS veces al mes y es
# normal (URBANO* y RE-*): se juzgan SOLO por coincidencia con las fechas
# planeadas — el Δ días (medida de retraso) no aplica, va null. Las demás
# rutas sí se miden contra la fecha planeada más cercana.
def _sin_medicion(ruta: str) -> bool:
    r = (ruta or "").upper()
    return "URBANO" in r or r.startswith("RE")


# ── Utilidades de mes ────────────────────────────────────────────────────────


def _parsear_mes(mes: str) -> date:
    """'AAAA-MM' → primer día del mes. Vacío/inválido → 400."""
    m = _REGEX_MES.match((mes or "").strip())
    if not m:
        raise HTTPException(status_code=400, detail="El mes debe venir como AAAA-MM")
    anio, mes_n = int(m.group(1)), int(m.group(2))
    if not 1 <= mes_n <= 12:
        raise HTTPException(status_code=400, detail=f"Mes inválido: {mes_n}")
    return date(anio, mes_n, 1)


def _mes_siguiente(d: date) -> date:
    return (d.replace(day=1) + timedelta(days=32)).replace(day=1)


def _mes_anterior(d: date) -> date:
    return (d.replace(day=1) - timedelta(days=1)).replace(day=1)


# ── Contexto de comparación (2 consultas por request) ───────────────────────

def _contexto_comparacion(cur, mes_inicio: date):
    """Trae el catálogo divipola→(ruta, cedi) y las fechas planeadas por ruta
    de una ventana de 3 meses (mes−1 a mes+1) — cubre cualquier pedido de la
    carga aunque su fecha preferente caiga en mes vecino."""
    ventana_desde = _mes_anterior(mes_inicio)
    ventana_hasta = _mes_siguiente(_mes_siguiente(mes_inicio))

    cur.execute("SELECT divipola, ruta, cedi FROM fmc.divipolas;")
    divipolas = {}
    for f in cur.fetchall():
        div = str(f["divipola"] or "").strip()
        if div:
            divipolas[div] = {
                "ruta": str(f["ruta"] or "").strip().upper(),
                "cedi": str(f["cedi"] or "").strip(),
            }

    cur.execute(
        """
        SELECT z.ruta, pe.fecha_entrega
        FROM fmc.programacion_entregas pe
        JOIN fmc.pacientes p ON p.cedula = pe.cedula
        JOIN fmc.divipolas  z ON z.divipola = p.divipola
        WHERE pe.estado <> 'CANCELADA'
          AND pe.fecha_entrega >= %s AND pe.fecha_entrega < %s
        """,
        (ventana_desde, ventana_hasta),
    )
    fechas_por_ruta: dict[str, set] = {}
    for f in cur.fetchall():
        ruta = str(f["ruta"] or "").strip().upper()
        if ruta:
            fechas_por_ruta.setdefault(ruta, set()).add(f["fecha_entrega"])

    return fechas_por_ruta, divipolas


def _clasificar(pedido: dict, fechas_por_ruta: dict, divipolas: dict, hoy: date) -> dict:
    """Añade al pedido dos dimensiones ORTOGONALES:

    1. ``estado`` — vs la PLANEACIÓN por ruta (en ruta / fuera / sin ruta...).
    2. ``entrega`` — vs el TIEMPO real (según fecha_entrega del TMS):
       ENTREGADO_A_TIEMPO | ENTREGADO_TARDE | VENCIDO_SIN_ENTREGAR |
       EN_TIEMPO | SIN_FECHA. ``dias_entrega`` = atraso (entregado tarde),
       días de vencido (vencido) o días restantes (en tiempo)."""
    fp = pedido.get("fecha_preferente")
    # Red de seguridad: divipolas de 7 dígitos (sin cero inicial) — se
    # normalizan al guardar (v3_pg) pero las cargas viejas ya guardadas
    # también deben cruzar contra el catálogo de 8 dígitos.
    div = _normalizar_divipola(pedido.get("divipola"))
    pedido["divipola"] = div
    info = divipolas.get(div)

    # ── Dimensión entrega/cumplimiento ──
    fe = pedido.get("fecha_entrega")
    pedido["dias_entrega"] = None
    if fp is None:
        pedido["entrega"] = "SIN_FECHA"
    elif fe is not None:
        if fe > fp:
            pedido["entrega"] = "ENTREGADO_TARDE"
            pedido["dias_entrega"] = (fe - fp).days
        else:
            pedido["entrega"] = "ENTREGADO_A_TIEMPO"
            pedido["dias_entrega"] = 0
    elif fp < hoy:
        pedido["entrega"] = "VENCIDO_SIN_ENTREGAR"
        pedido["dias_entrega"] = (hoy - fp).days
    else:
        pedido["entrega"] = "EN_TIEMPO"
        pedido["dias_entrega"] = (fp - hoy).days
    pedido["ruta"] = info["ruta"] if info else ""
    pedido["cedi"] = info["cedi"] if info else ""
    pedido["delta_dias"] = None
    pedido["fecha_planeada_cercana"] = None

    if fp is None:
        pedido["estado"] = "SIN_FECHA_PREFERENTE"
        return pedido
    if not info or not info["ruta"]:
        pedido["estado"] = "SIN_RUTA_MAPEADA"
        return pedido

    # Solo fechas planeadas del MISMO MES CALENDARIO del pedido.
    mes_fechas = {f for f in fechas_por_ruta.get(info["ruta"], set())
                  if f.year == fp.year and f.month == fp.month}

    if not mes_fechas:
        pedido["estado"] = "SIN_PLANEACION"
        return pedido
    if fp in mes_fechas:
        pedido["estado"] = "EN_RUTA"
        pedido["delta_dias"] = 0
        pedido["fecha_planeada_cercana"] = fp
        return pedido

    # Fuera de ruta lógica: fecha planeada más cercana. Empate de distancias
    # → gana la ANTERIOR (determinístico).
    cercana = min(mes_fechas, key=lambda f: (abs((f - fp).days), f > fp))
    pedido["estado"] = "FUERA_DE_RUTA_LOGICA"
    pedido["fecha_planeada_cercana"] = cercana
    # (2026-12-28/29, regla del usuario) URBANO* y RE-* salen VARIAS veces al
    # mes y es normal: se juzgan SOLO por coincidencia con las fechas
    # planeadas — el Δ días (medida de retraso) no aplica, va null.
    if _sin_medicion(info["ruta"]):
        pedido["delta_dias"] = None
    else:
        pedido["delta_dias"] = (fp - cercana).days
    return pedido


# ── Filtrado post-clasificación (compartido por /pedidos y /resumen) ────────

def _filtrar_pedidos(pedidos: list, cedi_f: str = "", ruta_f: str = "",
                     estado_f: str = "", tipo_ruta_f: str = "", q_f: str = "",
                     entrega_f: str = "") -> list:
    """Aplica los filtros de la barra sobre pedidos YA clasificados. El estado,
    el tipo de ruta y la entrega dependen de la clasificación (no vienen de
    SQL), por eso el filtrado es en memoria."""
    filtrados = pedidos
    if cedi_f:
        filtrados = [p for p in filtrados if (p["cedi"] or "").upper() == cedi_f]
    if ruta_f:
        filtrados = [p for p in filtrados if (p["ruta"] or "").upper() == ruta_f]
    if tipo_ruta_f == "URBANO":
        filtrados = [p for p in filtrados if "URBANO" in (p["ruta"] or "").upper()]
    elif tipo_ruta_f == "OTRAS":
        filtrados = [p for p in filtrados
                     if p["ruta"] and "URBANO" not in (p["ruta"] or "").upper()]
    if estado_f:
        filtrados = [p for p in filtrados if p["estado"] == estado_f]
    if entrega_f:
        filtrados = [p for p in filtrados if p["entrega"] == entrega_f]
    if q_f:
        filtrados = [p for p in filtrados
                     if q_f in (p["codigo_pedido"] or "").lower()
                     or q_f in (p["cliente_destino"] or "").lower()
                     or q_f in (p["divipola"] or "").lower()]
    return filtrados


# ── Resolución de carga ──────────────────────────────────────────────────────

def _carga_por_defecto(cur, mes_inicio: date):
    """Última carga (MAX id) que tenga pedidos con fecha preferente en el mes.
    None si no hay ninguna."""
    cur.execute(
        """
        SELECT MAX(id_carga) AS id FROM fmc.v3_pedidos
        WHERE fecha_preferente >= %s AND fecha_preferente < %s
        """,
        (mes_inicio, _mes_siguiente(mes_inicio)),
    )
    fila = cur.fetchone()
    return fila["id"] if fila else None


def _leer_carga(cur, id_carga):
    cur.execute(
        "SELECT id, fecha_carga, usuario, origen, total_pedidos, mes_referencia "
        "FROM fmc.v3_cargas WHERE id = %s;",
        (id_carga,),
    )
    return cur.fetchone()


# ── Endpoints ────────────────────────────────────────────────────────────────

@router.get("/cargas")
async def listar_cargas(usuario: str = Query(""), limite: int = Query(100, ge=1, le=500)):
    """Lotes acumulados en PostgreSQL (para el selector «Carga» del dashboard)."""
    _asegurar_schema_fmc()
    info = _resolver_usuario(usuario)
    _requiere(info, PERFILES_LECTURA, "ver las cargas V3")

    with _conexion() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                "SELECT id, fecha_carga, usuario, origen, total_pedidos, mes_referencia "
                "FROM fmc.v3_cargas ORDER BY id DESC LIMIT %s;",
                (limite,),
            )
            cargas = cur.fetchall()
    return {"cargas": [_serializar_carga(c) for c in cargas]}


def _serializar_carga(c: dict) -> dict:
    return {
        "id": c["id"],
        "fecha_carga": c["fecha_carga"],
        "usuario": c["usuario"],
        "origen": c["origen"],
        "total_pedidos": c["total_pedidos"],
        "mes_referencia": c["mes_referencia"],
    }


@router.get("/pedidos")
async def listar_pedidos(
    usuario: str = Query(""),
    mes: str = Query("", description="AAAA-MM (vacío = mes actual Bogotá)"),
    id_carga: int = Query(0, description="0/omitido = última carga con pedidos en el mes"),
    cedi: str = Query(""),
    ruta: str = Query(""),
    estado: str = Query(""),
    tipo_ruta: str = Query("", description="URBANO | OTRAS (vacío = todas). Clasifica por la ruta MAPEADA en fmc.divipolas"),
    entrega: str = Query("", description="ENTREGADO_A_TIEMPO | ENTREGADO_TARDE | VENCIDO_SIN_ENTREGAR | EN_TIEMPO | SIN_FECHA"),
    q: str = Query("", description="Búsqueda por código de pedido, cliente o divipola"),
    skip: int = Query(0, ge=0),
    limit: int = Query(100, ge=1, le=500),
):
    """Pedidos V3 de una carga, clasificados contra la planeación VIGENTE.

    El filtro por ``estado`` se aplica tras la clasificación (el estado no se
    guarda: depende de la planeación del momento), por eso ``total`` refleja
    el filtro compuesto y la paginación es en memoria."""
    _asegurar_schema_fmc()
    info = _resolver_usuario(usuario)
    _requiere(info, PERFILES_LECTURA, "ver la ejecución V3")

    mes_inicio = _parsear_mes(mes) if mes else _hoy_colombia().date().replace(day=1)
    mes_hasta = _mes_siguiente(mes_inicio)
    hoy = _hoy_colombia().date()
    cedi_f = (cedi or "").strip().upper()
    ruta_f = (ruta or "").strip().upper()
    estado_f = (estado or "").strip().upper()
    tipo_ruta_f = (tipo_ruta or "").strip().upper()  # '' | URBANO | OTRAS
    entrega_f = (entrega or "").strip().upper()
    q_f = (q or "").strip().lower()

    with _conexion() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            carga_id = id_carga or _carga_por_defecto(cur, mes_inicio)
            if not carga_id:
                return {
                    "items": [], "total": 0, "por_estado": {}, "rutas_disponibles": [],
                    "cedis_disponibles": [], "skip": skip,
                    "limit": limit, "carga": None, "cargas_disponibles": [],
                    "aviso": f"No hay cargas V3 con pedidos en {mes_inicio.strftime('%Y-%m')}",
                }

            fechas_por_ruta, divipolas = _contexto_comparacion(cur, mes_inicio)

            cur.execute(
                """
                SELECT p.id, p.id_carga, p.codigo_pedido, p.cliente_destino,
                       p.direccion_destino, p.divipola, p.fecha_pedido,
                       p.fecha_preferente, p.fecha_entrega, p.estado_pedido,
                       p.piezas, p.peso_real, p.bodega_origen,
                       p.municipio_destino, p.ruta_v3, p.planilla, p.usuario_carga
                FROM fmc.v3_pedidos p
                WHERE p.id_carga = %s
                  AND p.fecha_preferente >= %s AND p.fecha_preferente < %s
                ORDER BY p.fecha_preferente, p.codigo_pedido;
                """,
                (carga_id, mes_inicio, mes_hasta),
            )
            pedidos = [dict(f) for f in cur.fetchall()]
            carga = _leer_carga(cur, carga_id)

            # Cargas disponibles con pedidos en el mes (para el selector)
            cur.execute(
                """
                SELECT c.id, c.fecha_carga, c.usuario, c.origen, c.total_pedidos, c.mes_referencia
                FROM fmc.v3_cargas c
                WHERE EXISTS (
                    SELECT 1 FROM fmc.v3_pedidos p
                    WHERE p.id_carga = c.id
                      AND p.fecha_preferente >= %s AND p.fecha_preferente < %s
                )
                ORDER BY c.id DESC;
                """,
                (mes_inicio, mes_hasta),
            )
            disponibles = [_serializar_carga(c) for c in cur.fetchall()]

    for p in pedidos:
        _clasificar(p, fechas_por_ruta, divipolas, hoy)

    filtrados = _filtrar_pedidos(pedidos, cedi_f, ruta_f, estado_f, tipo_ruta_f, q_f, entrega_f)

    por_estado = {}
    for p in pedidos:  # conteo del mes completo (sin filtros cedi/ruta/q)
        por_estado[p["estado"]] = por_estado.get(p["estado"], 0) + 1
    por_entrega = {}
    for p in pedidos:
        por_entrega[p["entrega"]] = por_entrega.get(p["entrega"], 0) + 1

    # Catálogos para los dropdowns, EN CASCADA: las rutas listadas respetan
    # el filtro de TIPO de ruta y el CEDI (si eligió «Otras rutas» no se
    # listan urbanas; si eligió FUNZA solo sus rutas). El dropdown de CEDI
    # muestra todos los del mes.
    base_catalogo = _filtrar_pedidos(pedidos, cedi_f=cedi_f, tipo_ruta_f=tipo_ruta_f)
    rutas_disponibles = sorted({p["ruta"] for p in base_catalogo if p["ruta"]})
    cedis_disponibles = sorted({(p["cedi"] or "").strip().upper() or "SIN CEDI" for p in pedidos})

    return {
        "items": filtrados[skip:skip + limit],
        "total": len(filtrados),
        "por_estado": por_estado,
        "por_entrega": por_entrega,
        "rutas_disponibles": rutas_disponibles,
        "cedis_disponibles": cedis_disponibles,
        "skip": skip,
        "limit": limit,
        "carga": _serializar_carga(carga) if carga else None,
        "cargas_disponibles": disponibles,
    }


@router.get("/resumen")
async def resumen(
    usuario: str = Query(""),
    mes: str = Query("", description="AAAA-MM (vacío = mes actual Bogotá)"),
    id_carga: int = Query(0, description="0/omitido = última carga con pedidos en el mes"),
    cedi: str = Query(""),
    ruta: str = Query(""),
    estado: str = Query(""),
    tipo_ruta: str = Query("", description="URBANO | OTRAS (vacío = todas)"),
    entrega: str = Query("", description="Filtro por cumplimiento de entrega"),
):
    """Dashboard: KPIs por estado, por CEDI, top rutas fuera de ruta,
    distribución de deltas y serie diaria. Acepta los MISMOS filtros que
    /pedidos (aplicados tras clasificar): los gráficos y KPIs reflejan lo que
    la barra de filtros de la página está mostrando en la tabla."""
    _asegurar_schema_fmc()
    info = _resolver_usuario(usuario)
    _requiere(info, PERFILES_LECTURA, "ver el resumen de ejecución V3")

    mes_inicio = _parsear_mes(mes) if mes else _hoy_colombia().date().replace(day=1)
    mes_hasta = _mes_siguiente(mes_inicio)
    hoy = _hoy_colombia().date()
    cedi_f = (cedi or "").strip().upper()
    ruta_f = (ruta or "").strip().upper()
    estado_f = (estado or "").strip().upper()
    tipo_ruta_f = (tipo_ruta or "").strip().upper()
    entrega_f = (entrega or "").strip().upper()

    with _conexion() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            carga_id = id_carga or _carga_por_defecto(cur, mes_inicio)
            if not carga_id:
                return {"mes": mes_inicio.strftime("%Y-%m"), "carga": None, "kpi": _kpi_vacio(),
                        "por_cedi": [], "top_rutas_fuera": [], "distribucion_delta": [],
                        "serie_diaria": [], "evolucion_cargas": [],
                        "aviso": "No hay cargas V3 para el mes solicitado"}

            fechas_por_ruta, divipolas = _contexto_comparacion(cur, mes_inicio)

            # Carga seleccionada
            cur.execute(
                """
                SELECT p.* FROM fmc.v3_pedidos p
                WHERE p.id_carga = %s
                  AND p.fecha_preferente >= %s AND p.fecha_preferente < %s
                """,
                (carga_id, mes_inicio, mes_hasta),
            )
            pedidos = [_clasificar(dict(f), fechas_por_ruta, divipolas, hoy) for f in cur.fetchall()]
            carga = _leer_carga(cur, carga_id)

            # (2026-12-28) Mismos filtros que la tabla: los KPIs y gráficos se
            # recalculan sobre el subconjunto filtrado.
            pedidos = _filtrar_pedidos(pedidos, cedi_f, ruta_f, estado_f, tipo_ruta_f,
                                       entrega_f=entrega_f)

            # Evolución: TODAS las cargas con pedidos en el mes
            cur.execute(
                """
                SELECT p.id_carga, p.* FROM fmc.v3_pedidos p
                WHERE p.fecha_preferente >= %s AND p.fecha_preferente < %s
                ORDER BY p.id_carga;
                """,
                (mes_inicio, mes_hasta),
            )
            todos = cur.fetchall()
            cur.execute(
                "SELECT id, fecha_carga, usuario, origen, total_pedidos, mes_referencia "
                "FROM fmc.v3_cargas ORDER BY id;"
            )
            cargas_por_id = {c["id"]: _serializar_carga(c) for c in cur.fetchall()}

    # ── KPIs y desgloses (carga seleccionada) ──
    kpi = _kpi_vacio()
    kpi["total"] = len(pedidos)
    for p in pedidos:
        kpi[p["estado"].lower()] += 1
        kpi.setdefault(f"ent_{p['entrega'].lower()}", 0)
        kpi[f"ent_{p['entrega'].lower()}"] += 1
    kpi["pct_en_ruta"] = round(kpi["en_ruta"] * 100 / kpi["total"], 1) if kpi["total"] else 0.0
    entregados = kpi.get("ent_entregado_a_tiempo", 0) + kpi.get("ent_entregado_tarde", 0)
    kpi["pct_entregado"] = round(entregados * 100 / kpi["total"], 1) if kpi["total"] else 0.0

    por_cedi = {}
    for p in pedidos:
        clave = (p["cedi"] or "").strip().upper() or "SIN CEDI"
        c = por_cedi.setdefault(clave, {"cedi": clave, "total": 0, **{k: 0 for k in _ESTADOS}})
        c["total"] += 1
        c[p["estado"].lower()] += 1

    fuera = [p for p in pedidos if p["estado"] == "FUERA_DE_RUTA_LOGICA"]
    por_ruta = {}
    for p in fuera:
        clave = p["ruta"] or "SIN RUTA"
        r = por_ruta.setdefault(clave, {"ruta": clave, "cedi": p["cedi"], "total": 0,
                                        "suma_delta": 0, "con_delta": 0})
        r["total"] += 1
        # URBANOS sin delta (no se miden): solo cuentan al total.
        if p["delta_dias"] is not None:
            r["suma_delta"] += abs(p["delta_dias"])
            r["con_delta"] += 1
    top_rutas = sorted(por_ruta.values(), key=lambda r: -r["total"])[:10]
    top_rutas_fuera = [
        {"ruta": r["ruta"], "cedi": r["cedi"], "total": r["total"],
         "delta_promedio": round(r["suma_delta"] / r["con_delta"], 1) if r["con_delta"] else None}
        for r in top_rutas
    ]

    # Distribución de deltas (solo fuera de ruta CON delta — urbanos excluidos).
    # Sin rango 0: fuera de ruta implica fecha distinta, el delta nunca es 0.
    dist = {"1-3": 0, "4-7": 0, ">7": 0}
    for p in fuera:
        if p["delta_dias"] is None:
            continue  # urbanos: coincidencia pura, sin medida de días
        d = abs(p["delta_dias"])
        if d <= 3:
            dist["1-3"] += 1
        elif d <= 7:
            dist["4-7"] += 1
        else:
            dist[">7"] += 1
    distribucion_delta = [{"rango": rango, "total": n} for rango, n in dist.items()]

    # Serie diaria: total, fuera de ruta, entregados y vencidos por fecha preferente
    serie = {}
    for p in pedidos:
        if p["fecha_preferente"] is None:
            continue
        clave = p["fecha_preferente"].isoformat()
        s = serie.setdefault(clave, {"fecha": clave, "total": 0, "fuera": 0,
                                     "entregados": 0, "vencidos": 0})
        s["total"] += 1
        if p["estado"] == "FUERA_DE_RUTA_LOGICA":
            s["fuera"] += 1
        if p["entrega"] in ("ENTREGADO_A_TIEMPO", "ENTREGADO_TARDE"):
            s["entregados"] += 1
        elif p["entrega"] == "VENCIDO_SIN_ENTREGAR":
            s["vencidos"] += 1
    serie_diaria = [serie[k] for k in sorted(serie)]

    # Evolución entre cargas (histórico que justifica acumular)
    evolucion = []
    por_carga: dict[int, list] = {}
    for f in todos:
        por_carga.setdefault(f["id_carga"], []).append(_clasificar(dict(f), fechas_por_ruta, divipolas, hoy))
    for cid in sorted(por_carga):
        lote = por_carga[cid]
        en_ruta = sum(1 for p in lote if p["estado"] == "EN_RUTA")
        c = cargas_por_id.get(cid, {})
        evolucion.append({
            "id_carga": cid,
            "fecha_carga": c.get("fecha_carga"),
            "origen": c.get("origen", ""),
            "total": len(lote),
            "en_ruta": en_ruta,
            "pct_en_ruta": round(en_ruta * 100 / len(lote), 1) if lote else 0.0,
        })

    return {
        "mes": mes_inicio.strftime("%Y-%m"),
        "carga": _serializar_carga(carga) if carga else None,
        "kpi": kpi,
        "por_cedi": [por_cedi[k] for k in sorted(por_cedi)],
        "top_rutas_fuera": top_rutas_fuera,
        "distribucion_delta": distribucion_delta,
        "serie_diaria": serie_diaria,
        "evolucion_cargas": evolucion,
    }


_ESTADOS = ["en_ruta", "fuera_de_ruta_logica", "sin_ruta_mapeada",
            "sin_planeacion", "sin_fecha_preferente"]

_ENTREGAS = ["ent_entregado_a_tiempo", "ent_entregado_tarde",
             "ent_vencido_sin_entregar", "ent_en_tiempo", "ent_sin_fecha"]


def _kpi_vacio() -> dict:
    kpi = {e: 0 for e in _ESTADOS}
    kpi.update({e: 0 for e in _ENTREGAS})  # siempre presentes aunque vayan en 0
    kpi.update({"total": 0, "pct_en_ruta": 0.0, "pct_entregado": 0.0})
    return kpi

# ── Exportación a Excel (2026-12-29) ─────────────────────────────────────────

_ETIQUETAS_ESTADO = {
    "EN_RUTA": "En ruta", "FUERA_DE_RUTA_LOGICA": "Fuera de ruta",
    "SIN_RUTA_MAPEADA": "Sin ruta mapeada", "SIN_PLANEACION": "Sin planeación",
    "SIN_FECHA_PREFERENTE": "Sin f. preferente",
}
_ETIQUETAS_ENTREGA = {
    "ENTREGADO_A_TIEMPO": "Entregado", "ENTREGADO_TARDE": "Tarde",
    "VENCIDO_SIN_ENTREGAR": "Vencido", "EN_TIEMPO": "En tiempo", "SIN_FECHA": "Sin fecha",
}
_CODIGO_A_CEDI_EX = {"CO04": "BARRANQUILLA", "CO05": "CALI", "CO06": "BUCARAMANGA",
                     "CO07": "FUNZA", "CO09": "MEDELLIN"}


@router.get("/exportar-excel")
async def exportar_excel(
    usuario: str = Query(""),
    mes: str = Query("", description="AAAA-MM (vacío = mes actual Bogotá)"),
    id_carga: int = Query(0),
    cedi: str = Query(""),
    ruta: str = Query(""),
    estado: str = Query(""),
    tipo_ruta: str = Query(""),
    entrega: str = Query(""),
    q: str = Query(""),
):
    """Excel con el DETALLE clasificado de los pedidos V3, respetando los
    MISMOS filtros de la tabla (sin paginación: exporta todo el subconjunto)."""
    _asegurar_schema_fmc()
    info = _resolver_usuario(usuario)
    _requiere(info, PERFILES_LECTURA, "exportar la ejecución V3")

    mes_inicio = _parsear_mes(mes) if mes else _hoy_colombia().date().replace(day=1)
    mes_hasta = _mes_siguiente(mes_inicio)
    hoy = _hoy_colombia().date()
    cedi_f = (cedi or "").strip().upper()
    ruta_f = (ruta or "").strip().upper()
    estado_f = (estado or "").strip().upper()
    tipo_ruta_f = (tipo_ruta or "").strip().upper()
    entrega_f = (entrega or "").strip().upper()
    q_f = (q or "").strip().lower()

    with _conexion() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            carga_id = id_carga or _carga_por_defecto(cur, mes_inicio)
            if not carga_id:
                raise HTTPException(status_code=404, detail="No hay cargas V3 para el mes solicitado")
            fechas_por_ruta, divipolas = _contexto_comparacion(cur, mes_inicio)
            cur.execute(
                """
                SELECT p.* FROM fmc.v3_pedidos p
                WHERE p.id_carga = %s
                  AND p.fecha_preferente >= %s AND p.fecha_preferente < %s
                ORDER BY p.fecha_preferente, p.codigo_pedido;
                """,
                (carga_id, mes_inicio, mes_hasta),
            )
            pedidos = [_clasificar(dict(f), fechas_por_ruta, divipolas, hoy) for f in cur.fetchall()]
            carga = _leer_carga(cur, carga_id)

    pedidos = _filtrar_pedidos(pedidos, cedi_f, ruta_f, estado_f, tipo_ruta_f, q_f, entrega_f)
    if not pedidos:
        raise HTTPException(status_code=404, detail="No hay pedidos para los filtros seleccionados")

    # ── Generar el Excel (patrón _generar_excel_pedidos_v3) ──
    import io
    import openpyxl
    from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
    from fastapi.responses import StreamingResponse

    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Ejecución V3"

    header_fill = PatternFill("solid", fgColor="004D40")
    header_font = Font(bold=True, color="FFFFFF", size=10)
    center = Alignment(horizontal="center", vertical="center", wrap_text=True)
    left = Alignment(horizontal="left", vertical="center", wrap_text=True)
    thin = Border(left=Side(style="thin", color="BDBDBD"), right=Side(style="thin", color="BDBDBD"),
                  top=Side(style="thin", color="BDBDBD"), bottom=Side(style="thin", color="BDBDBD"))

    columnas = ["Código Pedido", "Cliente", "Ciudad", "Divipola", "Ruta (planeación)", "Ruta TMS",
                "CEDI", "F. Ruta", "F. Preferente", "Δ días", "Estado", "Entrega", "Días entrega",
                "Piezas", "Peso Real", "Estado TMS", "Planilla", "F. Entrega"]

    ws["A1"] = (f"Ejecución V3 — {mes_inicio.strftime('%Y-%m')} · carga #{carga_id} "
                f"({carga['fecha_carga'].strftime('%d/%m/%Y %H:%M')} · {carga['origen']}) · "
                f"generado {hoy.strftime('%d/%m/%Y')}")
    ws["A1"].font = Font(bold=True, size=12, color="004D40")
    ws.merge_cells(f"A1:{openpyxl.utils.get_column_letter(len(columnas))}1")

    for col, titulo in enumerate(columnas, 1):
        c = ws.cell(row=2, column=col, value=titulo)
        c.fill, c.font, c.alignment, c.border = header_fill, header_font, center, thin

    def _fecha(v):
        return v.strftime("%d/%m/%Y") if v else ""

    for fila, p in enumerate(pedidos, start=3):
        valores = [
            p.get("codigo_pedido", ""), p.get("cliente_destino", ""),
            p.get("municipio_destino", ""), p.get("divipola", ""),
            p.get("ruta", ""), p.get("ruta_v3", ""),
            _CODIGO_A_CEDI_EX.get((p.get("cedi") or "").upper(), p.get("cedi") or "SIN CEDI"),
            _fecha(p.get("fecha_planeada_cercana")), _fecha(p.get("fecha_preferente")),
            p.get("delta_dias") if p.get("delta_dias") is not None else "",
            _ETIQUETAS_ESTADO.get(p["estado"], p["estado"]),
            _ETIQUETAS_ENTREGA.get(p["entrega"], p["entrega"]),
            p.get("dias_entrega") if p.get("dias_entrega") is not None else "",
            p.get("piezas") if p.get("piezas") is not None else "",
            float(p["peso_real"]) if p.get("peso_real") is not None else "",
            p.get("estado_pedido", ""), p.get("planilla", ""),
            _fecha(p.get("fecha_entrega")),
        ]
        for col, v in enumerate(valores, 1):
            c = ws.cell(row=fila, column=col, value=v)
            c.border = thin
            c.alignment = left if col in (2, 3) else center

    anchos = {"A": 15, "B": 35, "C": 22, "D": 11, "E": 18, "F": 12, "G": 14, "H": 12,
              "I": 13, "J": 8, "K": 15, "L": 12, "M": 12, "N": 8, "O": 11, "P": 18, "Q": 12, "R": 13}
    for col, ancho in anchos.items():
        ws.column_dimensions[col].width = ancho
    ws.freeze_panes = "A3"

    buffer = io.BytesIO()
    wb.save(buffer)
    nombre = f"ejecucion_v3_{mes_inicio.strftime('%Y%m')}_{hoy.strftime('%Y%m%d_%H%M')}.xlsx"
    return StreamingResponse(
        io.BytesIO(buffer.getvalue()),
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f'attachment; filename="{nombre}"'},
    )
