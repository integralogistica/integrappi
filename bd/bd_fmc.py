# archivo: bd/bd_fmc.py
"""
Capa de datos del módulo «FMC Pacientes» — schema ``fmc`` de PostgreSQL.

Herramienta nueva (2026-12) para Fresenius Medical Care: tabla de pacientes
(cédula llave) + programación de próximas fechas de entrega con historial +
auditoría de TODA escritura (quién, cuándo, diff campo a campo, snapshot).

Decisiones (ver plan):
  - Schema propio ``fmc`` (aislamiento como el schema ``fin``), creado con DDL
    IDEMPOTENTE al primer request (``CREATE ... IF NOT EXISTS`` con flag en
    memoria + lock) — mismo patrón fail-safe de los índices de bd_postgres.py.
    NO se usa una segunda instancia de Alembic para 3 tablas.
  - POOL COMPARTIDO con bd_postgres (Render: un tercer pool presionaría RAM);
    todas las queries van schema-calificadas.
  - La auditoría se inserta EN LA MISMA TRANSACCIÓN del cambio: si el registro
    de auditoría falla, el cambio no se aplica (atomicidad; el schema ya está
    asegurado al tope de cada endpoint, así que un fallo aquí es un error real).
"""

import logging
import threading

import psycopg2.extras

from bd.bd_postgres import _conexion  # noqa: F401 — reexportado para el router

logger = logging.getLogger(__name__)

_SCHEMA_FMC_LISTO = False
_SCHEMA_FMC_LOCK = threading.Lock()

_DDL_FMC = """
CREATE SCHEMA IF NOT EXISTS fmc;

CREATE TABLE IF NOT EXISTS fmc.pacientes (
    id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    cedula          VARCHAR(20)  NOT NULL,
    sede            VARCHAR(120) NOT NULL DEFAULT '',
    nombre          VARCHAR(180) NOT NULL,
    direccion       TEXT         NOT NULL DEFAULT '',
    divipola        VARCHAR(10)  NOT NULL DEFAULT '',
    departamento    VARCHAR(80)  NOT NULL DEFAULT '',
    municipio       VARCHAR(80)  NOT NULL DEFAULT '',
    poblacion       VARCHAR(120) NOT NULL DEFAULT '',
    ruta            VARCHAR(60)  NOT NULL DEFAULT '',
    cedi            VARCHAR(30)  NOT NULL DEFAULT '',
    celular         VARCHAR(60)  NOT NULL DEFAULT '',
    activo          BOOLEAN      NOT NULL DEFAULT TRUE,
    creado_por      VARCHAR(60)  NOT NULL DEFAULT '',
    creado_en       TIMESTAMPTZ  NOT NULL DEFAULT now(),
    actualizado_por VARCHAR(60)  NOT NULL DEFAULT '',
    actualizado_en  TIMESTAMPTZ  NOT NULL DEFAULT now(),
    CONSTRAINT uq_fmc_pacientes_cedula UNIQUE (cedula)
);
CREATE INDEX IF NOT EXISTS idx_fmc_pacientes_nombre ON fmc.pacientes (nombre);

CREATE TABLE IF NOT EXISTS fmc.programacion_entregas (
    id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    cedula          VARCHAR(20) NOT NULL
                    REFERENCES fmc.pacientes(cedula) ON DELETE CASCADE,
    fecha_entrega   DATE        NOT NULL,
    dia_ancla       INT,                  -- día "ideal" del mes (2026-12-16)
    estado          VARCHAR(20) NOT NULL DEFAULT 'PROGRAMADA',
    nota            TEXT        NOT NULL DEFAULT '',
    creado_por      VARCHAR(60) NOT NULL DEFAULT '',
    creado_en       TIMESTAMPTZ NOT NULL DEFAULT now(),
    actualizado_por VARCHAR(60) NOT NULL DEFAULT '',
    actualizado_en  TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_fmc_prog_cedula_fecha UNIQUE (cedula, fecha_entrega)
);
CREATE INDEX IF NOT EXISTS idx_fmc_prog_fecha ON fmc.programacion_entregas (fecha_entrega);

CREATE TABLE IF NOT EXISTS fmc.divipolas (
    id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    divipola        VARCHAR(10)  NOT NULL,
    municipio       VARCHAR(80)  NOT NULL DEFAULT '',
    departamento    VARCHAR(80)  NOT NULL DEFAULT '',
    poblacion       VARCHAR(120) NOT NULL DEFAULT '',
    ruta            VARCHAR(60)  NOT NULL DEFAULT '',
    cedi            VARCHAR(30)  NOT NULL DEFAULT '',
    leadtime_urg    INT,
    leadtime_frl    INT,
    creado_por      VARCHAR(60)  NOT NULL DEFAULT '',
    creado_en       TIMESTAMPTZ  NOT NULL DEFAULT now(),
    actualizado_por VARCHAR(60)  NOT NULL DEFAULT '',
    actualizado_en  TIMESTAMPTZ  NOT NULL DEFAULT now(),
    CONSTRAINT uq_fmc_divipolas_divipola UNIQUE (divipola)
);
CREATE INDEX IF NOT EXISTS idx_fmc_divipolas_ruta ON fmc.divipolas (ruta);

CREATE TABLE IF NOT EXISTS fmc.auditoria (
    id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    fecha         TIMESTAMPTZ NOT NULL DEFAULT now(),
    actor_usuario VARCHAR(60)  NOT NULL DEFAULT '',
    actor_nombre  VARCHAR(120) NOT NULL DEFAULT '',
    actor_perfil  VARCHAR(30)  NOT NULL DEFAULT '',
    actor_origen  VARCHAR(10)  NOT NULL DEFAULT 'INTEGRA',
    accion        VARCHAR(20)  NOT NULL,
    entidad       VARCHAR(20)  NOT NULL,
    cedula        VARCHAR(20)  NOT NULL DEFAULT '',
    detalle       JSONB        NOT NULL DEFAULT '{}'::jsonb
);
CREATE INDEX IF NOT EXISTS idx_fmc_aud_entidad_fecha ON fmc.auditoria (entidad, fecha DESC);
CREATE INDEX IF NOT EXISTS idx_fmc_aud_cedula        ON fmc.auditoria (cedula, fecha DESC);

-- (2026-12-14, tarde) La zona vive SOLO en fmc.divipolas (decisión del
-- usuario: sin información doble): departamento/municipio/población/ruta/CEDI
-- salen de `pacientes` y se consultan por la llave divipola (LEFT JOIN).
-- Idempotente: en corridas nuevas las columnas ya no existen en el CREATE.
ALTER TABLE fmc.pacientes DROP COLUMN IF EXISTS municipio;
ALTER TABLE fmc.pacientes DROP COLUMN IF EXISTS departamento;
ALTER TABLE fmc.pacientes DROP COLUMN IF EXISTS poblacion;
ALTER TABLE fmc.pacientes DROP COLUMN IF EXISTS ruta;
ALTER TABLE fmc.pacientes DROP COLUMN IF EXISTS cedi;

-- (2026-12-14, tarde) El celular puede traer VARIOS números separados
-- (ej: 3125443396-312447744 = 21+ caracteres): VARCHAR(20) reventaba.
-- Además sede y celular son OPCIONALES (solo llegan cuando el paciente los tiene).
ALTER TABLE fmc.pacientes ALTER COLUMN celular TYPE VARCHAR(60);

-- (2026-12-15) Planeación de Entregas: tope de pacientes por día y por CEDI
-- (0 = sin tope definido, no alerta). Se edita solo desde /fmc/planeacion/topes.
-- (2026-12-16) Topes POR MES (decisión del usuario): 'GEN' = valor GENERAL
-- heredado por cualquier mes sin tope propio; una fila 'YYYY-MM' lo pisa solo
-- para ese mes (modificables mes a mes sin re-cargar todos).
CREATE TABLE IF NOT EXISTS fmc.topes_cedi (
    cedi            VARCHAR(30)  NOT NULL,
    mes             VARCHAR(7)   NOT NULL DEFAULT 'GEN',
    tope            INT          NOT NULL DEFAULT 0 CHECK (tope >= 0),
    actualizado_por VARCHAR(60)  NOT NULL DEFAULT '',
    actualizado_en  TIMESTAMPTZ  NOT NULL DEFAULT now(),
    CONSTRAINT pk_fmc_topes_cedi PRIMARY KEY (cedi, mes)
);
-- Migración de la tabla original (PK solo por cedi → cedi+mes), idempotente:
-- en BD nueva el CREATE ya trae la PK compuesta (el DROP/ADD la deja igual).
ALTER TABLE fmc.topes_cedi DROP CONSTRAINT IF EXISTS pk_fmc_topes_cedi;
ALTER TABLE fmc.topes_cedi ADD COLUMN IF NOT EXISTS mes VARCHAR(7) NOT NULL DEFAULT 'GEN';
DO $$
BEGIN
    ALTER TABLE fmc.topes_cedi ADD CONSTRAINT pk_fmc_topes_cedi PRIMARY KEY (cedi, mes);
EXCEPTION
    WHEN duplicate_table OR duplicate_object THEN NULL;  -- ya existe (re-run)
END $$;

-- Semilla de los topes GENERALES (usuario, 2026-12-16): BAQ/CO04 120 ·
-- CAL/CO05 100 · BUC/CO06 60 · FUN/CO07 200 · MED/CO09 80. No pisa ediciones.
INSERT INTO fmc.topes_cedi (cedi, mes, tope, actualizado_por) VALUES
    ('CO04', 'GEN', 120, 'SEED'),
    ('CO05', 'GEN', 100, 'SEED'),
    ('CO06', 'GEN', 60, 'SEED'),
    ('CO07', 'GEN', 200, 'SEED'),
    ('CO09', 'GEN', 80, 'SEED')
ON CONFLICT (cedi, mes) DO NOTHING;

-- (2026-12-16) Ancla de día del mes: la generación del mes siguiente la
-- PRESERVA (un 31 recortado a 30 en abril vuelve a intentar el 31 en mayo);
-- los movimientos manuales (drag & drop) la re-escriben con el día destino
-- (decisión del usuario: mover = nueva intención). NULL = el día de la propia
-- fecha (filas de semilla/autoasignación, que no vienen del generador).
ALTER TABLE fmc.programacion_entregas ADD COLUMN IF NOT EXISTS dia_ancla INT;

-- (2026-12-28) Ejecución V3: ACUMULADO de cargas de pedidos V3 (fuente Mongo
-- colección `v3`). Cada sync/carga manual = un lote en v3_cargas + sus pedidos
-- en v3_pedidos (histórico auditable; SIN unique de codigo_pedido a propósito).
-- Los estados de comparación contra la planeación NO se guardan: se calculan
-- en cada consulta (la planeación cambia por drag & drop en /fmc/planeacion).
CREATE TABLE IF NOT EXISTS fmc.v3_cargas (
    id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    fecha_carga    TIMESTAMPTZ NOT NULL DEFAULT now(),
    usuario        VARCHAR(60) NOT NULL DEFAULT '',
    origen         VARCHAR(10) NOT NULL,             -- sync | api | excel
    total_pedidos  INT NOT NULL DEFAULT 0,
    mes_referencia CHAR(7)   NOT NULL DEFAULT '',    -- 'YYYY-MM' mayor fecha_preferente (informativo)
    nota           TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_fmc_v3_cargas_fecha ON fmc.v3_cargas (fecha_carga DESC);

CREATE TABLE IF NOT EXISTS fmc.v3_pedidos (
    id                BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    id_carga          BIGINT NOT NULL REFERENCES fmc.v3_cargas(id) ON DELETE CASCADE,
    codigo_pedido     VARCHAR(40)  NOT NULL DEFAULT '',
    cliente_destino   TEXT NOT NULL DEFAULT '',
    direccion_destino TEXT NOT NULL DEFAULT '',
    divipola          VARCHAR(10)  NOT NULL DEFAULT '',
    fecha_pedido      DATE,
    fecha_preferente  DATE,                          -- convertida de DD/MM/YYYY del TMS
    fecha_entrega     DATE,
    estado_pedido     VARCHAR(40)  NOT NULL DEFAULT '',
    piezas            INT,
    peso_real         NUMERIC(12,3),
    bodega_origen     VARCHAR(30)  NOT NULL DEFAULT '',
    municipio_destino VARCHAR(120) NOT NULL DEFAULT '',
    ruta_v3           VARCHAR(60)  NOT NULL DEFAULT '',  -- ruta del TMS (informativa; la comparación usa fmc.divipolas.ruta)
    planilla          VARCHAR(60)  NOT NULL DEFAULT '',
    usuario_carga     VARCHAR(60)  NOT NULL DEFAULT '',
    fecha_carga       TIMESTAMPTZ  NOT NULL DEFAULT now()  -- denormalizada de v3_cargas para filtros baratos
);
CREATE INDEX IF NOT EXISTS idx_fmc_v3_pedidos_preferente ON fmc.v3_pedidos (fecha_preferente);
CREATE INDEX IF NOT EXISTS idx_fmc_v3_pedidos_divipola   ON fmc.v3_pedidos (divipola);
CREATE INDEX IF NOT EXISTS idx_fmc_v3_pedidos_codigo     ON fmc.v3_pedidos (codigo_pedido);
CREATE INDEX IF NOT EXISTS idx_fmc_v3_pedidos_carga      ON fmc.v3_pedidos (id_carga);
"""


def _asegurar_schema_fmc() -> None:
    """Crea/verifica el schema `fmc` UNA vez por proceso (idempotente).

    Fail-safe: si PG no está disponible, queda en log y el flag se reintenta
    en el siguiente request — nunca rompe el arranque del servidor.
    """
    global _SCHEMA_FMC_LISTO
    if _SCHEMA_FMC_LISTO:
        return
    with _SCHEMA_FMC_LOCK:
        if _SCHEMA_FMC_LISTO:
            return
        try:
            with _conexion() as conn:
                with conn.cursor() as cur:
                    cur.execute(_DDL_FMC)
            _SCHEMA_FMC_LISTO = True
            logger.info("[bd_fmc] Schema `fmc` verificado/creado")
        except Exception:
            logger.warning("[bd_fmc] No se pudo crear el schema `fmc`", exc_info=True)


# ── Diff de campos (antes → después) ─────────────────────────────────────────
# Puerto de _diff_campos de rutas/historial_tarifas.py (patrón tarifas), sin
# ObjectId (aquí es PostgreSQL) e ignorando además las columnas de sistema.
_IGNORAR_DIFF = {"id", "activo", "creado_por", "creado_en", "actualizado_por", "actualizado_en"}


def _limpiar_valor(v):
    """Normaliza para comparación (floats enteros → int: 1.0 == 1)."""
    if isinstance(v, dict):
        return {k: _limpiar_valor(x) for k, x in v.items()}
    if isinstance(v, list):
        return [_limpiar_valor(x) for x in v]
    if isinstance(v, float) and v == int(v):
        return int(v)
    return v


def _diff_campos(anterior: dict, nuevo: dict, ignorar: set | None = None) -> list:
    """Compara campo a campo la unión de claves. Devuelve
    [{campo, valor_anterior, valor_nuevo}] SOLO de lo que cambió."""
    ign = _IGNORAR_DIFF | (ignorar or set())
    cambios = []
    claves = sorted(k for k in set(list(anterior.keys()) + list(nuevo.keys())) if k not in ign)
    for campo in claves:
        va = _limpiar_valor(anterior.get(campo))
        vn = _limpiar_valor(nuevo.get(campo))
        if campo not in anterior:
            cambios.append({"campo": campo, "valor_anterior": None, "valor_nuevo": vn})
        elif campo not in nuevo:
            cambios.append({"campo": campo, "valor_anterior": va, "valor_nuevo": None})
        elif va != vn:
            cambios.append({"campo": campo, "valor_anterior": va, "valor_nuevo": vn})
    return cambios


# ── Auditoría ─────────────────────────────────────────────────────────────────
def _registrar_auditoria(cur, accion: str, entidad: str, cedula: str, info: dict,
                         detalle: dict | None = None) -> None:
    """INSERT del evento de auditoría CON EL CURSOR DE LA TRANSACCIÓN ACTIVA
    (mismo commit que el cambio: atomicidad — si la auditoría falla, el cambio
    no se aplica). ``cur`` ya pertenece a la transacción del endpoint.

    acciones: creacion | edicion | eliminacion | carga_masiva | programacion
    entidad:  paciente | programacion
    """
    origen = "CLIENTE" if (info.get("perfil") or "").upper() == "CLIENTE_FMC" else "INTEGRA"
    cur.execute(
        """
        INSERT INTO fmc.auditoria
            (actor_usuario, actor_nombre, actor_perfil, actor_origen,
             accion, entidad, cedula, detalle)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (
            info.get("usuario", ""),
            info.get("nombre", ""),
            info.get("perfil", ""),
            origen,
            accion,
            entidad,
            cedula or "",
            psycopg2.extras.Json(detalle or {}),
        ),
    )


# ── (2026-12-16) Autoasignación de fecha al NACER un paciente ─────────────────
# Regla del usuario: todo paciente nuevo entra a su RUTA; si la ruta se sirve
# VARIOS días del mismo mes (típico de las urbanas), al día con MENOS
# pacientes. Si la ruta aún no tiene días agendados, no se inventa nada (la
# primera fecha la pone Integra por las vías normales).

# Días por ruta desde hoy hasta ~fin del mes siguiente.
_SQL_DIAS_POR_RUTA = """
    SELECT COALESCE(NULLIF(z.ruta, ''), '') AS ruta, e.fecha_entrega, COUNT(*) AS n
    FROM fmc.programacion_entregas e
    JOIN fmc.pacientes p ON p.cedula = e.cedula
    LEFT JOIN fmc.divipolas z ON z.divipola = p.divipola
    WHERE e.fecha_entrega >= CURRENT_DATE
      AND e.fecha_entrega <= CURRENT_DATE + INTERVAL '62 days'
      AND e.estado <> 'CANCELADA'
    GROUP BY 1, 2;
"""


def _elegir_dia_ruta(dias) -> tuple | None:
    """``dias``: [(fecha, n)] de la ruta (desde hoy). Devuelve el día del
    PRIMER mes con días que tenga MENOS pacientes (empate → el más temprano)."""
    if not dias:
        return None
    primer_mes = min(d.year * 100 + d.month for d, _ in dias)
    del_mes = [(d, n) for d, n in dias if d.year * 100 + d.month == primer_mes]
    return min(del_mes, key=lambda dn: (dn[1], dn[0]))


def _autoasignar_fecha_ruta(cur, cedula: str, divipola: str, info: dict,
                            origen: str = "paciente_creado"):
    """Al NACER un paciente (modal/portal): si su ruta ya se atiende, lo agenda
    el día con menos pacientes de esa ruta. INSERT + auditoría EN LA MISMA
    transacción del llamador. Devuelve la fecha asignada o None (ruta vacía o
    sin días agendados — nada se inventa)."""
    cur.execute(
        "SELECT COALESCE(NULLIF(ruta, ''), '') AS ruta FROM fmc.divipolas WHERE divipola = %s;",
        [divipola],
    )
    fila = cur.fetchone()
    ruta = (fila or {}).get("ruta") or ""
    if not ruta:
        return None
    cur.execute(_SQL_DIAS_POR_RUTA)
    dias = [(f["fecha_entrega"], f["n"]) for f in cur.fetchall() if f["ruta"] == ruta]
    elegido = _elegir_dia_ruta(dias)
    if not elegido:
        return None
    fecha, n = elegido
    cur.execute(
        """
        INSERT INTO fmc.programacion_entregas
            (cedula, fecha_entrega, estado, nota, creado_por, actualizado_por)
        VALUES (%s, %s, 'PROGRAMADA', %s, %s, %s)
        ON CONFLICT (cedula, fecha_entrega) DO NOTHING;
        """,
        [cedula, fecha, "Asignado automáticamente al crear el paciente (día con "
                        "menos pacientes de la ruta)", info.get("usuario", ""), info.get("usuario", "")],
    )
    _registrar_auditoria(cur, "programacion", "programacion", cedula, info, {
        "origen": "autoasignacion_ruta",
        "flujo": origen,
        "ruta": ruta,
        "fecha": fecha.isoformat(),
        "pacientes_ese_dia": n,
    })
    return fecha


def _autoasignar_lote(cur, nuevos: list, info: dict) -> list:
    """Versión BATCH de la autoasignación para el importador Excel (mismos
    criterios que ``_autoasignar_fecha_ruta``): 3 queries + 1 INSERT masivo
    + UN evento de auditoría — el bucle fila-a-fila tardaría minutos contra
    el PG de Render. Varios pacientes nuevos de la MISMA ruta se reparten:
    los conteos se incrementan en memoria entre asignaciones.
    ``nuevos``: [(cedula, divipola)]. Devuelve [(cedula, fecha)]."""
    if not nuevos:
        return []
    cur.execute(_SQL_DIAS_POR_RUTA)
    dias_por_ruta: dict = {}
    for f in cur.fetchall():
        dias_por_ruta.setdefault(f["ruta"], []).append((f["fecha_entrega"], f["n"]))
    cur.execute(
        "SELECT divipola, COALESCE(NULLIF(ruta, ''), '') AS ruta FROM fmc.divipolas WHERE divipola = ANY(%s);",
        [sorted({d for _, d in nuevos})],
    )
    rutas = {f["divipola"]: f["ruta"] for f in cur.fetchall()}

    filas, detalle = [], []
    for cedula, divipola in nuevos:
        ruta = rutas.get(divipola) or ""
        if not ruta:
            continue
        elegido = _elegir_dia_ruta(dias_por_ruta.get(ruta) or [])
        if not elegido:
            continue
        fecha, n = elegido
        # El recién asignado cuenta para el siguiente paciente de la misma ruta.
        dias_por_ruta[ruta] = [(d, n + 1 if d == fecha else n) for d, n in dias_por_ruta[ruta]]
        filas.append((cedula, fecha,
                      "Asignado automáticamente al crear el paciente (día con menos pacientes de la ruta)",
                      info.get("usuario", ""), info.get("usuario", "")))
        detalle.append({"cedula": cedula, "ruta": ruta, "fecha": fecha.isoformat()})
    if filas:
        psycopg2.extras.execute_values(
            cur,
            """
            INSERT INTO fmc.programacion_entregas
                (cedula, fecha_entrega, estado, nota, creado_por, actualizado_por)
            VALUES %s
            ON CONFLICT (cedula, fecha_entrega) DO NOTHING;
            """,
            filas,
            page_size=500,
        )
        _registrar_auditoria(cur, "programacion", "programacion", "", info, {
            "origen": "autoasignacion_ruta",
            "flujo": "excel_pacientes",
            "resumen": {"asignadas": len(filas)},
            "filas": detalle[:2000],
        })
    return filas
