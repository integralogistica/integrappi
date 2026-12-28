# archivo: Funciones/v3_pg.py
"""
Hook de escritura PostgreSQL para los pedidos V3 (2026-12-28).

Cada sync/carga manual de V3 (que en Mongo reemplaza la colección `v3`) deja
además un LOTE ACUMULADO en el schema `fmc` de PostgreSQL:

    fmc.v3_cargas  → una fila por carga (fecha, usuario, origen, total)
    fmc.v3_pedidos → una fila por pedido de esa carga (histórico auditable)

Mongo queda intacto (el cruce viejo de pacientes_medical_care.py sigue
dependiendo de él); este espejo alimenta el submódulo «Ejecución V3» que
compara cada pedido contra la planeación vigente.

TOLERANTE A FALLOS por diseño: si PostgreSQL no está disponible el llamador
solo recibe {'ok': False, 'error': ...} y un warning en log — el flujo de
carga en Mongo NUNCA se rompe por un fallo de PG.
"""

import logging
from datetime import datetime, date
from decimal import Decimal, InvalidOperation

import psycopg2.extras

from bd.bd_fmc import _conexion, _asegurar_schema_fmc, _registrar_auditoria

logger = logging.getLogger(__name__)


def _parsear_fecha_ddmmyyyy(valor) -> date | None:
    """Convierte 'DD/MM/YYYY' (formato en que v3 guarda las fechas) a date.

    Tolerante: None/''/formato ilegible → None (el pedido no se pierde, la
    comparación lo reportará como SIN_FECHA_PREFERENTE)."""
    if not valor or not isinstance(valor, str):
        return None
    texto = valor.strip()
    if not texto:
        return None
    for fmt in ('%d/%m/%Y', '%Y-%m-%d'):
        try:
            return datetime.strptime(texto.split(' ')[0], fmt).date()
        except ValueError:
            continue
    return None


def _a_timestamp(valor):
    """Coercea 'YYYY-MM-DD HH:MM:SS' (formato de fecha_carga en Mongo) a
    datetime; None/ilegible → now() (la columna es NOT NULL y un NULL explícito
    pisaría el DEFAULT de PostgreSQL)."""
    if valor:
        try:
            return datetime.strptime(str(valor).strip()[:19], '%Y-%m-%d %H:%M:%S')
        except ValueError:
            pass
    return datetime.now()


def _normalizar_divipola(valor) -> str:
    """Los divipolas DANE son de 8 dígitos; el TMS a veces los trae de 7 sin
    el cero inicial (5250000 → 05250000). Regla del usuario 2026-12-28: se
    completa con cero a la izquierda ANTES de guardar en PostgreSQL."""
    s = str(valor or '').strip()
    if len(s) == 7 and s.isdigit():
        return '0' + s
    return s


def _a_int(valor):
    """Coercea el string del TMS a int; None/ilegible → None."""
    if valor is None:
        return None
    try:
        return int(str(valor).strip())
    except (ValueError, TypeError):
        return None


def _a_decimal(valor):
    """Coercea el string del TMS a Decimal; None/ilegible → None."""
    if valor is None:
        return None
    try:
        return Decimal(str(valor).strip())
    except (ValueError, TypeError, InvalidOperation):
        return None


def guardar_v3_en_postgres(documentos: list, usuario: str, origen: str, nota: str = "") -> dict:
    """Persiste un lote completo de pedidos V3 en el schema `fmc`.

    Args:
        documentos: lista de dicts con el schema del documento Mongo `v3`
            (los mismos que _mapear_campos_siscore / la carga de Excel).
        usuario: quién disparó la carga ('sync_api' en el sync automático).
        origen: 'sync' | 'api' | 'excel'.
        nota: texto libre para v3_cargas.nota.

    Returns:
        {'ok': True, 'id_carga': N, 'insertados': M, 'descartados_sin_fecha': K}
        o {'ok': False, 'error': ...} — NUNCA levanta excepción.
    """
    if not documentos:
        return {'ok': False, 'error': 'lote vacío'}

    try:
        _asegurar_schema_fmc()

        filas = []
        descartados_sin_fecha = 0
        for doc in documentos:
            fecha_preferente = _parsear_fecha_ddmmyyyy(doc.get('fecha_preferente'))
            if fecha_preferente is None:
                descartados_sin_fecha += 1
            filas.append((
                str(doc.get('codigo_pedido', ''))[:40],
                str(doc.get('cliente_destino', '')),
                str(doc.get('direccion_destino', '')),
                _normalizar_divipola(doc.get('divipola'))[:10],
                _parsear_fecha_ddmmyyyy(doc.get('fecha_pedido')),
                fecha_preferente,
                _parsear_fecha_ddmmyyyy(doc.get('fecha_entrega')),
                str(doc.get('estado_pedido', ''))[:40],
                _a_int(doc.get('piezas')),
                _a_decimal(doc.get('peso_real')),
                str(doc.get('bodega_origen', ''))[:30],
                str(doc.get('municipio_destino', ''))[:120],
                str(doc.get('ruta', ''))[:60],       # ruta_v3 (informativa)
                str(doc.get('planilla', ''))[:60],
                str(doc.get('usuario_carga', usuario))[:60],
                _a_timestamp(doc.get('fecha_carga')),
            ))

        # mes_referencia informativo: 'YYYY-MM' de la mayor fecha preferente
        fechas = [f[5] for f in filas if f[5] is not None]
        mes_referencia = max(fechas).strftime('%Y-%m') if fechas else ''

        with _conexion() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO fmc.v3_cargas (usuario, origen, total_pedidos, mes_referencia, nota)
                    VALUES (%s, %s, %s, %s, %s)
                    RETURNING id
                    """,
                    (usuario[:60], origen[:10], len(filas), mes_referencia, nota),
                )
                id_carga = cur.fetchone()[0]

                psycopg2.extras.execute_values(
                    cur,
                    """
                    INSERT INTO fmc.v3_pedidos
                        (id_carga, codigo_pedido, cliente_destino, direccion_destino, divipola,
                         fecha_pedido, fecha_preferente, fecha_entrega, estado_pedido,
                         piezas, peso_real, bodega_origen, municipio_destino, ruta_v3,
                         planilla, usuario_carga, fecha_carga)
                    VALUES %s
                    """,
                    [(id_carga, *fila) for fila in filas],
                    page_size=500,
                )

                _registrar_auditoria(
                    cur, 'carga', 'v3_pedidos', '',
                    {'usuario': usuario, 'perfil': 'SISTEMA' if origen == 'sync' else ''},
                    {'id_carga': id_carga, 'origen': origen, 'total': len(filas),
                     'descartados_sin_fecha': descartados_sin_fecha},
                )

        logger.info(f"[v3_pg] Carga {id_carga} ({origen}): {len(filas)} pedidos en PostgreSQL")
        return {
            'ok': True,
            'id_carga': id_carga,
            'insertados': len(filas),
            'descartados_sin_fecha': descartados_sin_fecha,
        }

    except Exception as e:
        logger.warning(f"[v3_pg] No se pudo guardar el lote en PostgreSQL: {e}", exc_info=True)
        return {'ok': False, 'error': str(e)}
