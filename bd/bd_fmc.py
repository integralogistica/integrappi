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
CREATE TABLE IF NOT EXISTS fmc.topes_cedi (
    cedi            VARCHAR(30)  NOT NULL,
    tope            INT          NOT NULL DEFAULT 0 CHECK (tope >= 0),
    actualizado_por VARCHAR(60)  NOT NULL DEFAULT '',
    actualizado_en  TIMESTAMPTZ  NOT NULL DEFAULT now(),
    CONSTRAINT pk_fmc_topes_cedi PRIMARY KEY (cedi)
);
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
