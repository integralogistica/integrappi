# Integra API - Backend (FastAPI)

## SICE-TAC por web service RNDC

La integración SOAP, sus variables, endpoints administrativos, persistencia y
procedimiento de validación están documentados en [`docs/SICETAC_SOAP.md`](docs/SICETAC_SOAP.md).

API REST para el sistema de gestión de pedidos y pacientes Medical Care.

## Endpoints Principales

### Base de Usuarios (`/baseusuarios`)
- `PATCH /{id}/clientes-aprobacion` - Actualizar alcance de aprobación por cliente en Otros Costos (`[]` = TODOS; valida contra el catálogo `clientes_otros_costos`)
- `POST /` - Crear usuario
- `GET /` - Listar usuarios
- `GET /{id}` - Obtener usuario por ID
- `PUT /{id}` - Actualizar usuario completo
- `PATCH /{id}/datos` - Actualizar datos básicos (nombre, correo, regional, celular, clave, usuario)
- `PATCH /{id}/clientes` - Actualizar clientes permitidos
- `PATCH /{id}/perfil` - Cambiar perfil de usuario
- `PATCH /{id}/activo` - Activar/desactivar usuario
- `DELETE /{id}` - Eliminar usuario
- `POST /login` - Login de usuario
- `POST /loginseguridad` - Login seguridad
- `POST /loginConductor` - Login conductor
- `GET /perfiles-disponibles` - Lista de perfiles válidos
- `GET /perfiles-meta` - Matriz de perfiles con grupo/etiqueta/descripción (para el formulario agrupado de GestionUsuarios; 2026-11-25)
- `GET /despachadores` - Lista de despachadores

### Pacientes Medical Care (`/pacientes-medical-care`)
- Carga masiva de pacientes desde Excel
- Obtener pacientes con paginación
- Recalcular cruce con V3 (SSE para progreso)
- Obtener ocupación de rutas
- Obtener V3 sin paciente (con filtros)
- Obtener histórico por meses
- Exportar a Excel
- Gestión de cronograma de pacientes

### Pedidos V3 (`/pedidos-v3`)
- `GET /` - Obtener pedidos V3 con paginación y filtros
  - Parámetros: `skip`, `limit`, `estado`, `mes_actual`, `bodega`
  - **Filtro por `bodega_origen`** para restringir por regional
- `GET /estados` - Lista de estados únicos
- `POST /cargar-masivo-stream` - Carga desde Excel (SSE)
- `POST /cargar-desde-api-stream` - Sincronización desde API Siscore (SSE)
- `GET /exportar-excel` - Exportar a Excel
  - **Respeta filtro por `bodega_origen`**
- `PUT /{id}` - Actualizar pedido
- `DELETE /{id}` - Eliminar pedido

### Siscore Consultas (`/siscore`)
- `POST /consultar-planillas` - Consulta planillas en API de Siscore V3
  - **Parámetros**:
    - `planillas`: Lista de planillas a buscar
    - `fecha_inicio`, `fecha_fin`: Rango de fechas (opcional, se calcula automáticamente si está vacío)
    - `perfil`: Perfil del usuario (para determinar filtro por regional)
    - `centro_distribucion`: Centro de distribución del usuario (para operativos)
  - **Rango automático**: 40 días hábiles hacia atrás desde hoy
  - **Días hábiles**: Excluye fines de semana y festivos de Colombia
  - **Filtro por regional**:
    - Perfiles globales (ADMIN, COORDINADOR, CONTROL, ANALISTA): `centro_distribucion = "TODOS"`
    - Perfiles operativos: Envía su regional (con conversión CO07 → "FUNZA - SAN DIEGO 7G")
  - **Incluye pedidos manuales**: `incluir_pedidos_manuales = "SI"`
  - **Timeout**: 5 minutos para consultas largas
  - **Proxy**: Configuración opcional vía variable de entorno `VULCANO_PROXY_URL`
- `GET /test-connection` - Prueba de conexión con Siscore
- `POST /consultar-tarifa` - Consulta tarifa según ruta y tipo de vehículo
- `POST /guardar-solicitud` - Guarda solicitud en `solicitud_veh_medical`
- `POST /enviar-tramite` - Envía a `tramite_fmc`
- `GET /obtener-solicitudes-pendientes` - Obtiene solicitudes sin enviar (filtrado por usuario/perfil)
- `POST /guardar-busqueda` - Guarda planillas en `pedidos_medical`
  - **Parámetro adicional**: `planillas_a_eliminar` - Lista de planillas a eliminar (para fusión)
- `GET /obtener-resultados-recientes` - Obtiene todas las planillas guardadas
- `PUT /actualizar-planilla-pedidos` - Actualiza planilla en `pedidos_medical`
- `PUT /actualizar-estado-planilla` - Actualiza estado de aprobación
- `DELETE /eliminar-planilla` - Elimina una planilla de `pedidos_medical` (con trazabilidad)
  - **Campos actualizables**: `tarifa_base`, `requiere_descargue`, `punto_adicional`, `desvio`, `aforo`, `placa`, `tipo_veh_sicetac`
  - **Gestión de estados**: `estado`, `aprobado_por`, `fecha_aprobacion`
  - **Campo de causal**: `causal` (OBLIGATORIO si hay sobrecosto)
- `POST /exportar-planillas-excel` - Exporta planillas a Excel (columna de Observaciones/causal; desde 2026-07-31 también **Ahorro** + **Observación Ahorro** al final de la hoja `plantilla`)

### Causales (`/causales`)
- `GET /causales` - Obtiene causales activas para dropdown de fusión
- `GET /causales/todas` - Obtiene todas las causales (activas e inactivas) - solo admin
- `POST /causales` - Crea nueva causal de fusión
- `PUT /causales/{id}` - Actualiza causal (nombre, activo/inactivo)
- `POST /causales/inicializar` - Inicializa causales por defecto si no existen

### Sync V3 (`/sync-v3`)
- `POST /recalcular` - Recalcular cruce completo
- `POST /notificar-retraso-operacion` - Enviar notificaciones
- `GET /estado` - Estado de última sincronización

## Filtros por Regional

### Campo `bodega_origen`

Los pedidos V3 tienen un campo `bodega_origen` que indica la regional:

| Código | Regional       |
|--------|----------------|
| CO04   | BARRANQUILLA   |
| CO05   | CALI           |
| CO06   | BUCARAMANGA    |
| CO07   | FUNZA          |
| CO09   | MEDELLIN       |

### Implementación del Filtro

**En endpoints GET:**
```python
if bodega:
    filtro['bodega_origen'] = bodega
```

**En frontend:**
- OPERADORES obtienen su regional de cookies
- Se mapea nombre de regional a código (CALI → CO05)
- Se pasa como parámetro `bodega` a la API

## Base de Datos

### Colecciones

- **`baseusuarios`** - Usuarios del sistema
- **`pacientes_medical_care`** - Pacientes de Medical Care
- **`v3`** - Pedidos V3 sincronizados
- **`cache_cruce_mc`** - Cache del cruce pacientes-V3
- **`notificaciones_mc_historial`** - Historial de notificaciones
- **`powerbi_notificaciones`** - Datos para PowerBI
- **`solicitud_veh_medical`** - Solicitudes de vehículos con estados de aprobación
- **`pedidos_medical`** - Planillas consultadas en Siscore (documentos independientes)
- **`causales`** - Causales para fusión de planillas
- **`pedidos_medical_historico`** - Planillas movidas después de importación Vulcano (histórico)
- **`config_otros_costos`** - ⚠️ Tabla de **configuración** de costos por `tipo_vehiculo` (`valor_punto_adicional`, `cargue_descargue`, `max_puntos` y versiones `_cliente`). La carga `POST /fletes/cargar-otros-costos` (`rutas/fletes.py`) y la leen los recálculos de `rutas/pedidos.py` (fusión `/pedidos/fusionar-vehiculos` y cálculo masivo). **No es** lo mismo que las solicitudes de Otros Costos.
- **`otros_costos`** - Solicitudes del módulo Otros Costos (ciclo activo). **No es** la configuración de arriba.
- **`historico_otros_costos`** - Solicitudes de otros costos pagadas
- **`anulados_otros_costos`** - Solicitudes de otros costos anuladas
- **`clientes_otros_costos`** - Catálogo de clientes sugeridos en el formulario de Otros Costos (`GET /otros-costos/clientes`; auto-siembra 9 clientes por defecto la primera vez)
- **`proveedores_otros_costos`** - Catálogo de proveedores por concepto de costo del formulario de Otros Costos (`GET /otros-costos/proveedores`; auto-siembra `PROVEEDORES_OTROS_COSTOS_DEFAULT` la primera vez; editable directo en Mongo con documentos `{ "nombre": ..., "nit": ... }`). El **NIT** queda almacenado para uso futuro (pagos/contabilidad); el endpoint devuelve sólo los nombres (el dropdown no cambió). 2026-10-13: catálogo reconstruido en prod — 26 documentos: `OTROS` y `CONDUCTOR CONTRATA` (sin NIT) + 24 proveedores con NIT. Nombres canónicos según la tabla de NITs (M.K. SOLUCIONES LOGÍSTICAS SAS, G4S … SA, ORGANIZACIÓN TERPEL SA).
- **`causales_otros_costos`** - Catálogo de causales/tipos de costo del formulario de Otros Costos (`GET /otros-costos/tipos-costo`; auto-siembra 14 causales por defecto la primera vez, editable en Mongo)
- **`bancos_otros_costos`** - Catálogo de bancos del formulario de Otros Costos y de Cuentas por Placa (`GET /otros-costos/bancos`; auto-siembra `BANCOS_OTROS_COSTOS_DEFAULT`, 30 bancos con código)
- **`cuentas_por_placa`** - Catálogo «Cuentas por Placa»: datos bancarios/conductor por placa scoped por regional (`rutas/cuentas_placa.py`). Índice unique `(placa, regional)` — una placa puede repetirse entre regionales, no dentro de la misma. `regional` guarda el código CO + `regional_info {co, regional, bodega}`

> **⚠️ REGLA DE ORO — una colección = un propósito.** Nunca reuses el nombre de una colección existente para un módulo/ruta nuevo. Hasta el 2026-07-29 la configuración de Pedidos y las solicitudes de Otros Costos **compartían** `otros_costos`: cada recarga del Excel hacía `delete_many({})` y borraba las solicitudes, y la configuración terminó vacía (rompió la fusión con *"No hay configuración de 'otros_costos' para el tipo 'TRACTOMULA'"*). Antes de crear un módulo: (1) revisa los nombres de colección ya usados en esta lista y con `grep 'db\["' rutas/`; (2) antes de cualquier `delete_many({})`, confirma que la colección sea de **un único propósito**; (3) si necesitas una tabla de configuración/parámetros, usa su propia colección (`config_*`), nunca la de las solicitudes.

## Tecnologías

- **Framework:** FastAPI
- **Python:** 3.13
- **Base de datos:** MongoDB
- **SSE:** Server-Sent Events para progreso en tiempo real
- **Excel:** openpyxl
- **HTTP:** httpx para llamadas a APIs externas

## Optimizaciones Recientes (2026-05-08)

- **Nuevo endpoint `/siscore/consultar-planillas`**: Consulta de planillas en API Siscore V3
  - Cálculo automático de rango de 40 días hábiles
  - Filtrado por perfil y regional
  - Incluye pedidos manuales
  - Timeout de 5 minutos para consultas largas
  - Proxy configurable para llamadas externas

## Actualizaciones Recientes (2026-05-27)

### Sistema de Consecutivos Únicos para Planillas

- **Formato del consecutivo**: `REGIONAL-YYYYMMDD-NUMERO`
  - Ejemplo: `FUNZA-20260527-1`, `MEDELLIN-20260527-1`
- **Independiente por regional y fecha**: Cada regional tiene su propia secuencia por fecha
- **Reutilización de huecos**: Si se elimina una planilla, su número queda disponible
- **Planillas fusionadas**: Usan el mismo número base con letras (A, B, C...)
  - Ejemplo: `FUNZA-20260527-1A`, `FUNZA-20260527-1B`
- **Asignación automática**: El sistema asigna el menor número disponible al guardar
- **Visible en frontend**: Columna "Consecutivo" en la tabla de planillas

**Reglas de generación**:
1. Busca consecutivos existentes para la misma regional y fecha
2. Identifica números usados (individuales) y fusiones activas
3. Para planillas individuales: asigna el menor número disponible
4. Para fusiones: usa el mismo número base con letras A, B, C...
5. Si se elimina una fusión completa, el número base queda libre
6. Si se elimina una planilla dentro de una fusión, la letra queda disponible

**Campos en MongoDB**:
- `consecutivo`: Consecutivo completo (ej: `FUNZA-20260527-1A`)
- `consecutivo_base`: Base sin letra (ej: `FUNZA-20260527-1`)
- `numero_consecutivo`: Solo el número (ej: `1`)
- `letra_consecutivo`: Letra si es fusión (ej: `A`)
- `es_fusionada_consecutivo`: Booleano si es parte de una fusión

## Actualizaciones Recientes (2026-05-26)

### Sistema de Estados de Aprobación para Planillas

- **Cuatro estados de aprobación**: PREAPROBADO, REQUIERE_APROBACION_COORDINADOR, REQUIERE_APROBACION_CONTROL, APROBADO
  - **PREAPROBADO**: El total solicitado es igual o menor al teórico
  - **REQUIERE_APROBACION_COORDINADOR**: El total solicitado es mayor al teórico, diferencia ≤ 7%
  - **REQUIERE_APROBACION_CONTROL**: El total solicitado es mayor al teórico, diferencia > 7%
  - **APROBADO**: Planilla aprobada por coordinador, control o admin

### Reglas de Aprobación por Perfil

| Perfil | Coordinador (≤7%) | Control (>7%) | Sin Tarifa (=$0) | Observaciones |
|--------|-------------------|---------------|------------------|---------------|
| ADMIN | ✅ | ✅ | ✅ | Puede aprobar todo |
| CONTROL | ✅ | ✅ | ✅ | Puede aprobar todo |
| COORDINADOR | ✅ | ❌ | ✅ | Solo hasta 7% y sin tarifa |
| ANALISTA | ❌ | ❌ | ✅ | Solo PREAPROBADO → APROBADO (sin sobrecosto; 2026-09-17) |
| OPERATIVO | ❌ | ❌ | ❌ | No puede aprobar |

**Caso especial: Flete teórico = $0**
- Cuando `tarifa_calculada` = 0, la planilla se marca visualmente
- Fondo gris oscuro con borde izquierdo gris
- Badge "SIN TARIFA" adicional
- Funciona normalmente: edición, guardado, aprobación
- No requiere CONTROL exclusivo (coord. puede aprobar)

### Gestión de Causales para Modificaciones

- **Causal OBLIGATORIO** cuando hay sobrecosto (total > teórico)
- **Causal opcional** cuando no hay sobrecosto (total ≤ teórico)
- **Auto-limpieza**: La causal se elimina automáticamente si el total vuelve a ser ≤ teórico
- **Validación en backend**: No permite guardar si hay sobrecosto sin causal

### Trazabilidad Completa de Planillas

**Campos de trazabilidad en `pedidos_medical`**:
- `usuario_registro`: Usuario que consultó/registró la planilla
- `usuario_modificacion`: Último usuario que editó la planilla
- `fecha_modificacion`: Fecha de la última modificación
- `usuario_solicitud_autorizacion`: Usuario que hizo el cambio que requirió autorización
- `fecha_solicitud_autorizacion`: Fecha en que se solicitó autorización
- `aprobado_por`: Usuario que aprobó la planilla
- `fecha_aprobacion`: Fecha de aprobación
- `historial_cambios`: Array con todas las modificaciones realizadas

**Estructura del historial de cambios**:
```json
{
  "historial_cambios": [
    {
      "fecha": "2026-05-26T17:14:45.553Z",
      "usuario": "PPRUEBA",
      "accion": "edicion",
      "campos_modificados": [
        {
          "campo": "tarifa_base",
          "valor_anterior": 500000,
          "valor_nuevo": 550000
        }
      ],
      "causal": "lleva paqueteo"
    },
    {
      "fecha": "2026-05-26T18:30:00.000Z",
      "usuario": "COORDINADOR",
      "accion": "cambio_estado",
      "campos_modificados": [
        {
          "campo": "estado",
          "valor_anterior": "REQUIERE_APROBACION",
          "valor_nuevo": "APROBADO"
        }
      ]
    }
  ]
}
```

**Endpoint `/actualizar-planilla-pedidos`**:
- Recibe parámetro `usuario_modificacion` para trazabilidad
- Compara valores anteriores con nuevos para detectar cambios
- Agrega entrada al historial por cada modificación
- Registra usuario y fecha de solicitud de autorización cuando estado → REQUIERE_APROBACION

**Endpoint `/actualizar-estado-planilla`**:
- Agrega entrada al historial cuando cambia el estado
- Registra quién aprobó (usuario + fecha)

**Exportación a Excel**:
- Columnas de trazabilidad: Usuario Registro, Usuario Modificación, Fecha Modificación, Usuario Solicitud Aut., Fecha Solicitud Aut., Aprobado Por, Fecha Aprobación

### Persistencia en MongoDB

- **Fusión de planillas**: Las planillas originales se eliminan de MongoDB al fusionar
- **División de planillas**: La planilla fusionada se elimina al dividir
- **Endpoint `/guardar-busqueda`**: Recibe `planillas_a_eliminar` para borrar documentos

## Actualizaciones Recientes (2026-06-03)

### Fix: Fusión de planillas después de importación Vulcano

**Problema**: Al fusionar planillas que ya habían sido movidas a `pedidos_medical_historico` por la importación Vulcano, las planillas originales seguían apareciendo en el histórico porque la fusión solo actualizaba `pedidos_medical`.

**Solución**:

1. **`guardar-busqueda` (fusión)**:
   - Ahora ejecuta `delete_many` en **ambas** colecciones (`pedidos_medical` y `pedidos_medical_historico`)
   - Elimina las planillas originales completamente, no las marca
   - Los datos originales se preservan en `fusion_info.datos_originales` dentro de la planilla fusionada

2. **`dividir-fusion` (división)**:
   - Lee `fusion_info.datos_originales` de la planilla fusionada
   - Reconstruye cada planilla original con `insert_one` en `pedidos_medical`
   - Incluye todos los campos: consecutivo, tarifa, estado, etc.
   - Elimina la planilla fusionada

### Nuevo campo: `flete_cobrado_fmc`

- **Cálculo**: `piezas × $20,000`
- **Almacenado en**: `pedidos_medical` y `pedidos_medical_historico`
- **Se incluye en**:
  - `guardar-busqueda`: Almacenado como campo del documento
  - `dividir-fusion`: Restaurado desde `datos_originales`

**Estructura actualizada del documento**:
```json
{
  "planilla": "824986",
  "piezas": 15,
  "peso_real": 396,
  "flete_cobrado_fmc": 300000,
  "total_solicitado": 500000,
  "consecutivo": "FUNZA-20260603-1"
}
```

### Endpoints de Histórico

- `GET /siscore/historico`: Obtiene planillas de `pedidos_medical_historico` (las originales fusionadas ya no existen porque fueron eliminadas)
- `POST /siscore/historico/exportar-excel`: Exporta a Excel (consistente con la vista). Incluye «% Uso» (decimal con formato `0,0%` y semáforo de fuente) tras «Vehículo SICETAC»

### Recálculo de Estado

- **Edición automática**: Cualquier modificación en "Editar Planilla" recalcula el estado
- **Cálculo explícito**: Usa valores de `tempEdicion` para evitar datos obsoletos
- **Reset de aprobación**: Si el estado era APROBADO y hay modificaciones, se mantiene APROBADO

### Campos de Estado en `pedidos_medical`

```json
{
  "estado": "PREAPROBADO",
  "aprobado_por": null,
  "fecha_aprobacion": null,
  "causal": "lleva paqueteo",
  "usuario_registro": "PPRUEBA",
  "usuario_modificacion": "COORDINADOR",
  "fecha_modificacion": "2026-05-26T18:30:00.000Z"
}
```

## Optimizaciones Recientes (2026-05-06)

- **Filtro por regional:** Ahora usa `bodega_origen` directamente en consulta MongoDB (antes cruzaba rutas)
- **Count_documents:** El total respeta todos los filtros aplicados
- **Skip/Limit:** Se aplican en base de datos, no en Python
- **Indexado:** Índice en `fecha_preferente` para optimizar consultas por mes

## Estructura del Proyecto

```
integrappi/
├── main.py                 # Entry point
├── bd/
│   └── bd_cliente.py      # Cliente MongoDB
├── rutas/
│   ├── baseusuarios.py     # Gestión de usuarios
│   ├── pacientes_medical_care.py  # Pacientes y cruce
│   ├── pedidos_v3.py      # Pedidos V3
│   ├── siscore_consultas.py  # Consultas a Siscore (planillas)
│   └── ...                # Otras rutas
├── Funciones/
│   ├── normalizacion_medical_care.py
│   └── sync_api_v3.py      # Sincronización V3
└── requirements.txt        # Dependencias
```

## Cálculo de Días Hábiles

Para el módulo de Solicitud de Vehículos, el sistema implementa cálculo de días hábiles para Colombia:

### Festivos Considerados
- **Festivos fijos**: 1 de enero, 6 de enero, 1 de mayo, 20 de julio, 7 de agosto, 8 de diciembre, 25 de diciembre
- **Festivos móviles**: Jueves Santo, Viernes Santo, Ascensión, Corpus Christi, Sagrada Eucaristía
- **Fines de semana**: Sábados y domingos

### Implementación
- Cálculo de Pascua usando algoritmo de Meeus/Jones/Butcher
- Ley Emiliani: festivos que caen en martes se mueven al lunes anterior
- Función `_obtener_festivos_colombia(anio)` retorna lista en formato YYYY-MM-DD
- Función `_calcular_rango_3_dias_habiles()` retrocede 40 días hábiles desde hoy

## Actualizaciones Recientes (2026-06-16)

### Nuevo módulo: Indicadores de Transporte (`rutas/indicadores_transporte.py`)

Endpoints para el dashboard de indicadores de transporte del frontend:

- **`GET /indicadores-transporte/guias`**: Indicadores agregados (KPIs, gráficos, distribución por cliente)
  - Filtros: `fecha_inicio`, `fecha_fin`, `estado`, `cliente` (múltiple), `anio` (múltiple), `mes` (múltiple)
  - Devuelve: KPIs (totales, conteo por estado, piezas, toneladas), `datosGrafico` (pedidos por día/estado), `datosCajas` (cajas por día/estado), `datosPorCliente`, `datosCajasPorCliente` (cajas reales por cliente/estado), listas de estados/clientes/años disponibles
  - **Filtro de cliente**: La lista de clientes (`clientes_lista`) SIEMPRE devuelve todos los disponibles (sin aplicar filtro de cliente), mientras que los datos sí se filtran por cliente
- **`GET /indicadores-transporte/guias/detalle`**: Registros individuales de un día específico
  - Filtros: `fecha`, `cliente` (múltiple), `estado` (múltiple)

#### Características técnicas
- **Conexión a PostgreSQL** vía `psycopg2-binary` (variables de entorno `PG_HOST`, `PG_PORT`, `PG_DATABASE`, `PG_USUARIO`, `PG_CLAVE`)
- **Agregación server-side**: usa `GROUP BY`, `COUNT FILTER`, `SUM` en SQL en lugar de traer registros individuales (rendimiento tipo Power BI)
- Filtro de año convertido a **rangos de fecha** (sargable) para aprovechar índices
- Columnas `piezas`/`kilos` (tipo `text`) convertidas a numérico con `CASE WHEN ... ~ '^[0-9]+...'`
- Tabla origen: `informe_guias_tms`
- Dependencia agregada: `psycopg2-binary==2.9.10` en `requirements.txt`
- Router registrado en `main.py` como `ruta_indicadores_transporte`

#### Variables de entorno necesarias (Render / GitHub Secrets)
- `PG_HOST`, `PG_PORT`, `PG_DATABASE`, `PG_USUARIO`, `PG_CLAVE`

#### Índices recomendados en PostgreSQL
```sql
CREATE EXTENSION IF NOT EXISTS pg_trgm;
CREATE INDEX idx_guias_cliente_trgm ON informe_guias_tms USING gin (nombre_cliente gin_trgm_ops);
CREATE INDEX idx_guias_fecha ON informe_guias_tms (fecha_emision);
CREATE INDEX idx_guias_fecha_cliente ON informe_guias_tms (fecha_emision, nombre_cliente);
```

## Actualizaciones Recientes (2026-06-16)

### Mejoras en el módulo de Indicadores de Transporte

- **Nuevo campo `datosCajasPorCliente`**: Ahora el endpoint `/indicadores-transporte/guias` devuelve cajas reales por cliente y estado
  - Antes: El frontend calculaba cajas por cliente usando proporciones basadas en conteo de guías (incorrecto)
  - Ahora: El backend calcula directamente la suma de piezas por cliente y estado
  - Query SQL: `SELECT cliente, estado, SUM(piezas) FROM informe_guias_tms GROUP BY cliente, estado`

- **Corrección del filtro de clientes**: La lista de clientes ahora siempre muestra todos los disponibles
  - **Problema**: Al seleccionar un cliente, el dropdown solo mostraba ese cliente, impidiendo selección múltiple
  - **Solución**: Crear cláusula WHERE separada (`where_sin_cliente`) que excluye el filtro de cliente
  - **Resultado**: `clientes_lista` siempre contiene todos los clientes, mientras que los datos sí se filtran

- **Separación de consultas**:
  - **Datos (KPIs, gráficos)**: Usan `where` con todos los filtros incluyendo cliente
  - **Lista de clientes**: Usa `where_sin_cliente` sin filtro de cliente
  - Ambas consultas comparten filtros de año, mes, estado, y rango de fechas

### Impacto en el Frontend

- **Gráfico "Cajas por Cliente"**: Ahora muestra valores correctos sin distorsión por proporción
- **Filtro de Cliente**: Transformado en dropdown estilo Power BI con checkboxes
  - Búsqueda interna dentro del dropdown
  - Selección múltiple sin restricciones
  - Visualización clara de clientes seleccionados
- **Optimización móvil**: Lista interactiva de clientes en pantallas pequeñas (≤768px)
  - Gráfico de pie oculto en móvil
  - Lista touch-friendly con indicadores de color
  - Panel de información del cliente seleccionado

## Actualizaciones Recientes (2026-06-18)

### Bot de scraping de Siscore (reemplazo del WS de planillas)

El WS de Siscore V3 (`integra-wms.appsiscore.com/app/ws/informe_v3.php`) dejó de funcionar para la consulta de planillas. Se implementó un **bot con Playwright** que scrapea el portal `https://integra.appsiscore.com/app/index.php` y devuelve la misma estructura que consume el frontend.

**Nuevos archivos:**
- `Funciones/bot_siscore.py` — núcleo del bot: login, navegación del menú (SB Admin 2: GESTIÓN DE INFORMES → básica → Informes Mensajeros → Planilla de despacho), captura del popup, descarga del Excel por planilla y lectura. Incluye **`BotSessionManager`**: reúsa la sesión entre requests (mantiene el navegador logueado vivo sobre un `ProactorEventLoop` dedicado) para no loguearse en cada consulta y **evitar bloqueos del TMS** por exceso de logins; re-loguea solo al expirar (TTL configurable).
- `Funciones/siscore_excel_mapper.py` — lee el Excel (que el portal entrega como **HTML disfrazado de `.xls`** vía `pd.read_html`), descarta la fila de pie de página, normaliza columnas, mapea al contrato del frontend y enriquece **Ruta/Departamento** desde la colección `divipolas`.

**Nuevo endpoint:** `POST /siscore/consultar-planillas-bot`
- Mismo request/response que `/siscore/consultar-planillas` (el endpoint viejo **se conserva intacto**).
- Mapeo de campos del Excel: `Entidad`→Cliente Origen, `Guia`→Codigo Pedido, `Destino`→Municipio Destino, `Peso`→Peso Real, `Piezas`, `Placa`, `Manifiesto`.

**Consideraciones técnicas:**
- **Proxy autorizado**: el TMS solo admite IPs autorizadas. El tráfico sale por el proxy de Digital Ocean `64.227.95.70:3128` (var `SISCORE_BOT_PROXY_URL`) con **auth nativa de Playwright** (no requiere forwarder local, a diferencia de Chrome/Selenium crudo).
- **Windows + uvicorn**: el loop de uvicorn es `SelectorEventLoop`, que no soporta `subprocess` (lanzar Chromium). El bot corre en un `ProactorEventLoop` dedicado (endpoint `def` síncrono + wrapper `consultar_planillas_via_bot_sync`). En Linux (Render) es no-op.
- **Variables de entorno** (Render/local): `SISCORE_BOT_USER`, `SISCORE_BOT_PASS`, `SISCORE_BOT_PROXY_URL`, `SISCORE_BOT_HEADED`, `SISCORE_BOT_SESSION_TTL`, `SISCORE_BOT_REQUEST_TIMEOUT`, `SISCORE_BOT_DOWNLOAD_DIR`, y `MONGO_URI`.
- **Dependencias** añadidas a `requirements.txt`: `playwright==1.49.0`, `lxml==5.3.0`.
- **Deploy en Render**: `Dockerfile` (imagen oficial `mcr.microsoft.com/playwright/python:v1.49.0`, ya trae Chromium + deps), `render.yaml`, `.dockerignore`. `main.py` ahora respeta la variable `PORT`.

### Prevención de colisión de consecutivos tras "Importar Vulcano"
- **Problema**: `_generar_consecutivo` solo consultaba `pedidos_medical`; al moverse las planillas a `pedidos_medical_historico` (Vulcano), sus consecutivos dejaban de verse y se podían **reutilizar** el mismo día.
- **Solución**: ahora consulta **también `pedidos_medical_historico`** al calcular el número máximo usado → los consecutivos históricos quedan **reservados**.
- **Índice**: se crea un índice sobre `consecutivo` en ambas colecciones (idempotente, en el arranque del backend) para que la consulta por prefijo (`^REGIONAL-YYYYMMDD-`) sea rápida aunque el histórico crezca a miles/millones.

### Regional guardada como bodega para OPERATIVO
- Al guardar (`guardar-busqueda`), si el perfil es **OPERATIVO**, el campo `regional` se guarda como la **bodega de origen** (CALI→YUMBO, BARRANQUILLA→JUAN MINA, MEDELLIN→GIRARDOTA) mediante `regional_a_origen_bodega`. El consecutivo **no** se transforma (sigue con el nombre, ej: `CALI-...`). Solo aplica a OPERATIVO.

### Exportación a Excel (`exportar-planillas-excel`)
- **Origen**: `CALI` → `YUMBO` (junto al ya existente `BARRANQUILLA` → `JUAN MINA`).
- **Cliente**: `FRESENIUS KABI` → `900402080` (junto al ya existente `FRESENIUS MEDICAL CARE` → `901689684`), vía diccionario `CLIENTE_A_NIT` (insensible a mayúsculas/espacios).

## Actualizaciones Recientes (2026-06-19)

### Exportación a Excel — planillas fusionadas y KABI (`/siscore/exportar-planillas-excel`)
- **Planillas fusionadas → filas separadas**: una planilla fusionada ya no se exporta como una sola fila. Se generan **N filas** (una por cada planilla original en `fusion_info.datos_originales`), cada una con su **consecutivo original** y sus datos propios (cliente, destino, piezas, peso). El campo **"Flete unidad"** (`total_solicitado`) se **reparte proporcionalmente por piezas** (división entera; la última fila absorbe el residuo → suma exacta). Helpers: `_repartir_flete`, `_expandir_doc_a_filas`, `_consecutivo_original`, `_escribir_fila_planilla`, `_mapear_tipo_vehiculo`.
- **FRESENIUS KABI → filas duplicadas por destinatario**: para KABI, además de la fila normal, se genera **una fila por cada Nombre único** de `registros_detalle` (todas con el mismo consecutivo y datos), donde **"Ubicación Descargue"** = `FKC_<Nombre>_<Cedula>`. FRESENIUS MEDICAL CARE sigue con una sola fila. Helpers: `_es_cliente_kabi`, `_expandir_fila_kabi`.

### Detalle por guía en MongoDB (`guardar-busqueda`)
- Nuevo campo **`registros_detalle`** en cada documento de `pedidos_medical`: array con un item por guía/fila del Excel del portal, incluyendo **`Cedula`**, `Nombre`, `Direccion`, `Producto`, `Valor Declarado`, etc. (para auditoría).
- `dividir-fusion` reconstruye `registros_detalle` desde `datos_originales`.
- `obtener-resultados-recientes` lo excluye con projection `{"registros_detalle": 0}` para no inflar la carga de la tabla.
- Mapper (`Funciones/siscore_excel_mapper.py`): `mapear_fila_a_registro` ahora expone todos los campos reconocidos del Excel (`Cedula`, `Origen`, `Producto`, `Codigo`, `Mensajero`, `Usuario`, `Conductor`, `Fecha`, `Estado`, `Valor Declarado`).

### División de consecutivo en carros (NUEVO)
- **`POST /siscore/dividir-consecutivo`**: divide una planilla en hasta **4 carros** (consecutivo con letra: `3A`, `3B`, `3C`, `3D`). El frontend envía el peso de cada carro; el backend valida que la **suma de pesos == peso total** (±1 kg), duplica los datos de la original en cada carro con su peso/tipo/flete propios, guarda `division_info` (snapshot de la original) en cada carro y elimina la original. Helper: `_generar_consecutivo_division`.
- **`POST /siscore/unir-carros`**: revierte la división (elimina los carros y reconstruye la original desde `division_info.datos_original`).

### Rutas: listado y asignación manual (NUEVO)
- **`GET /siscore/rutas`**: devuelve las rutas con tarifa (`distinct("ruta")` sobre `fletes_rutas_fmc`), para el autocompletar del frontend.
- **`actualizar-planilla-pedidos`**: ahora persiste el campo `ruta` (edición de ruta desde el modal). `guardar-busqueda` ya persistía `ruta`; el frontend ahora la asigna obligatoriamente antes de guardar.

## Actualizaciones Recientes (2026-07-28)

### Nuevo módulo: Otros Costos (`rutas/otros_costos.py`)

Gestión de costos adicionales posteriores al servicio (parqueadero, peaje, cargue, horas extra, etc.) asociados a pedidos de Vulcano del histórico. Router `/otros-costos`, registrado en `main.py`.

**Colecciones**: `otros_costos` (activo), `historico_otros_costos` (pagadas), `anulados_otros_costos` (anuladas). Lookup en `pedidos_medical_historico`. Movimientos entre colecciones con patrón delete-first + insert idempotente.

> **⚠️ No confundir con `config_otros_costos`.** Esa es la tabla de configuración de Pedidos (`valor_punto_adicional`/`cargue_descargue` por `tipo_vehiculo`, cargada por `POST /fletes/cargar-otros-costos` en `rutas/fletes.py`). Hasta 2026-07-29 **ambas compartían la colección `otros_costos`** y se borraban mutuamente (la recarga del Excel hacía `delete_many({})` sobre las solicitudes, y la configuración terminó vacía). Desde entonces están separadas: este módulo es el **único** dueño de `otros_costos`; la configuración vive en `config_otros_costos`.

**Seguridad**: el perfil NO se confía del frontend. Cada endpoint recibe `usuario` y lo resuelve en `baseusuarios` (`_resolver_usuario`) para autorizar con el perfil real. Umbral coordinador `LIMITE_COORDINADOR = 500000`.

**Endpoints**:
- `GET /otros-costos/tipos-costo`, `GET /otros-costos/bancos`, `GET /otros-costos/tipos-cuenta` — enums para dropdowns
- `POST /otros-costos/buscar-pedidos` — busca en `pedidos_medical_historico` (tolerante a ceros a la izquierda y separadores)
- `POST /otros-costos/verificar-duplicado` — advertencia de duplicados (no bloquea)
- `POST /otros-costos/crear` — crea en `borrador` o `pendiente_aprobacion`
- `PUT /otros-costos/editar` — sólo si no está aprobada/pagada/anulada
- `POST /otros-costos/enviar-aprobacion`, `/aprobar`, `/marcar-tramite-vulcano`, `/devolver`, `/rechazar`, `/registrar-pago`, `/anular`
- `GET /otros-costos/` — listado paginado con filtros (scope por perfil)
- `GET /otros-costos/{consecutivo}` — detalle + trazabilidad
- `GET /otros-costos/historico` y `/historico/{consecutivo}`
- `POST /otros-costos/exportar-excel`

**Permisos por perfil**:
| Acción | Perfiles |
|--------|----------|
| Crear / editar (propias, pre-aprobación) | OPERATIVO, ADMIN |
| Aprobar ≤ $500.000 | COORDINADOR, CONTROL, ADMIN |
| Aprobar > $500.000 | CONTROL, ADMIN |
| Marcar trámite Vulcano (`tramite_vulcano` ok/pendiente) | ANALISTA, ADMIN |
| Devolver / Rechazar | COORDINADOR, CONTROL, ADMIN |
| Registrar pago (requiere `tramite_vulcano == "ok"`) | FINANCIERO, ADMIN |
| Anular | ADMIN |

**Trazabilidad**: cada acción agrega a `historial_movimientos` `{accion, estado_anterior, estado_nuevo, usuario, nombre_usuario, rol, fecha(UTC), observacion, ip}`. Datos bancarios (`numero_cuenta`, `cedula_titular`) enmascarados en las respuestas salvo FINANCIERO/ADMIN. **Adjuntos**: desde 2026-08-28 las solicitudes admiten hasta 10 archivos (ver sección de esa fecha).

**Perfil FINANCIERO** agregado a `PERFILES_VALIDOS` en `baseusuarios.py`. Consecutivo `OC-AAAAMMDD-NNNN` (índice unique + reintento ante colisión).

## Actualizaciones Recientes (2026-07-31)

### Otros Costos — paso ANALISTA «trámite Vulcano» y formulario de un solo pedido

- **Nuevo eslabón del flujo**: `aprobado → [tramite_vulcano = "ok" marcado por ANALISTA] → pagado`. Al aprobar nace `tramite_vulcano = "pendiente"` (campo `tramite_vulcano_info` + movimiento de acción `tramite_vulcano`).
- **`POST /otros-costos/marcar-tramite-vulcano`** (ANALISTA + ADMIN): avanza `→ok` o revierte `→pendiente`, solo sobre aprobados (update atómico).
- **`POST /otros-costos/registrar-pago`**: bloquea con `422` hasta que `tramite_vulcano == "ok"`; su filtro atómico también lo exige (anti-doble-pago coherente).
- **Scope por perfil**: FINANCIERO ve en activos solo `aprobado` + `tramite_vulcano == "ok"` (su bandeja = listos para pagar); ANALISTA ve `aprobado` (para tramitar/revertir).
- **Frontend** (`OtrosCostosP`): botón que alterna OK/Revertir (tabla + modal); el de **Pagar** solo aparece con `tramite_vulcano == "ok"`. Perfil ANALISTA habilitado como **rol compartido** en MEDICAL_CARE (no es micro-portal).
- **Formulario «Nueva solicitud»**: una planilla = **un solo** pedido de Vulcano. Label en singular y validación que rechaza varios (separadores `, - ; /`) tanto al Buscar como al Guardar.

### SolicitudVehiculos — pedido Vulcano por planilla en fusiones

Antes, al asignar el pedido **manualmente** sobre una fusión, el `pedido_vulcano` quedaba en el raíz de toda la fusión y se movía al histórico de golpe, perdiendo la asociación pedido↔planilla. Ahora el flujo manual hace la misma cascada que el Excel.

- **Helper compartido `_procesar_pedido_vulcano(consecutivo, pedido, usuario, requiere_aprobado=False)`** en `siscore_consultas.py`: cascada completa (búsqueda raíz no-fusionada → histórico; original embebido en `fusion_info.datos_originales` → asignación con `array_filters`, evaluación de completitud, concatenación `", ".join(pedidos)` en el raíz y paso al histórico **solo cuando TODOS** los originales tienen pedido, + notificación WhatsApp). Devuelve `{tipo: normal|fusion_parcial|fusion_completa|no_encontrado|no_aprobado}` sin lanzar `HTTPException`.
  - `POST /siscore/importar-vulcano`: refactorizado para usar el helper (mismo comportamiento, sin duplicación).
  - `POST /siscore/asignar-pedido-manual`: usa el helper con `requiere_aprobado=True` (sigue validando `APROBADO`). La firma del request no cambia (`consecutivo, pedido, usuario`).
- **Frontend** (`app/SolicitudVehiculos/page.tsx`, `handleAsignarPedidoManual`): si la fila es una fusión, modal con **un campo de pedido por cada planilla original** (precargado si ya tenía); asigna secuencialmente y muestra resumen (asignados / fusiones completadas / parciales pendientes / errores). Planilla no fusionada → Swal simple.
- **Histórico** (`HistoricoPedidosP`): columna **"Pedido Vulcano"** por original en la tabla de planillas originales de la fusión (el listado ya filtra por `pedido_vulcano` raíz concatenado, así que buscar un pedido encuentra la fusión y se ve a qué planilla pertenece).

## Actualizaciones del 2026-07-31 (2.ª tanda) — Ahorro/observación en planillas y clientes de Otros Costos

### Campos `ahorro` y `observacion` en planillas (SolicitudVehiculos)
El usuario operativo puede registrar, en el modal **Editar Planilla**, un **ahorro** (numérico, **máx. $5.000.000**) y una **observación** que lo justifique (ej: evitó un vehículo adicional por una fusión). **No afecta** total solicitado, diferencia ni estado: es metadato. Aplica a registros nuevos/ediciones (los pasados quedan en `0`/`""`).

- **`PUT /siscore/actualizar-planilla-pedidos`** (`siscore_consultas.py`): el modelo `ActualizarPlanillaPedidosRequest` y `campos_actualizar` ahora incluyen `ahorro`/`observacion`; validación **HTTP 400** si `ahorro > 5.000.000`.
- **Persistencia**: se guardan en `pedidos_medical`; viajan **solos** al histórico porque `_procesar_pedido_vulcano` copia el documento completo a `pedidos_medical_historico`, y sobreviven al re-consultar porque `guardar-busqueda` hace `$set` (no replace).
- **Excel `POST /siscore/exportar-planillas-excel`**: dos columnas nuevas **al final** de la hoja `plantilla` → "Ahorro" (numérico) y "Observación Ahorro" (texto, máx 300 car.). En planillas fusionadas el ahorro va sólo en la primera fila para no duplicar la suma.
- **Indicadores de Fletes** (`indicadores_fletes.py`, `GET /indicadores-fletes/resumen`): la pipeline de KPIs ahora suma `ahorro` (`"$sum": _num("ahorro")`) y lo devuelve en `kpis.ahorro`; redondeado como moneda COP. *(Módulo eliminado el 2026-08-19; registro histórico.)*

### Catálogo de clientes de Otros Costos (`otros_costos.py`)
- **`GET /otros-costos/clientes`**: devuelve los clientes sugeridos para el campo Cliente del formulario. **Auto-siembra** la colección `clientes_otros_costos` con 9 clientes por defecto la primera vez (si está vacía); a partir de ahí es editable directamente en Mongo (documentos `{ "nombre": "..." }`) sin tocar código.
- **Fix UI OtrosCostos**: los SweetAlert de "Guardar y enviar", aprobar, pagar, etc. quedaban detrás del modal (overlay a `z-index: 9999` vs. Swal por defecto ~1060). Solución: `.swal2-container { z-index: 99999 !important; }` en `OtrosCostosP/estilos.css`.

## Actualizaciones Recientes (2026-08-03)

### Otros Costos — búsqueda de pedidos: datos individuales en planillas fusionadas

**Problema**: al buscar un pedido de Vulcano en el formulario «Nueva solicitud» (`POST /otros-costos/buscar-pedidos`), si el pedido estaba dentro de una **planilla fusionada**, la búsqueda hacía match sobre la fusión entera (`pedido_vulcano` raíz = concatenado de todos los pedidos) y proyectaba los campos **top-level del vehículo fusionado** (piezas/peso totales, destino único), no los del pedido individual → el usuario veía datos que no correspondían sólo a su pedido.

**Fix** (`rutas/otros_costos.py`): `_buscar_pedidos_historico` ahora detecta si el documento es una fusión (`fusion_info.es_fusionada`) y, en ese caso, recorre `fusion_info.datos_originales[]`, localiza el original cuyo `pedido_vulcano`/`codigo_pedido` coincide con el buscado y lo proyecta con **sus datos propios** (piezas, peso, placa, destino, cliente, regional, etc.). Nueva función `_proyeccion_pedido_desde_original(original, doc_fusion)`; los campos comunes del vehículo (`manifiesto`, `transportador`) se toman del documento raíz. Las planillas **no fusionadas** siguen proyectándose igual que antes. Sólo backend; el frontend no cambió.

> **Modelo de fusiones en `pedidos_medical_historico`**: al fusionar, los originales se eliminan y el documento fusionado guarda los campos top-level **agregados** y `pedido_vulcano` **concatenado** (`"120795, 120796, ..."`); los datos individuales por pedido se conservan en `fusion_info.datos_originales[]`. Cualquier lookup por pedido en esta colección debe leer de ahí (no del raíz) cuando `fusion_info.es_fusionada` sea verdadero.

## Actualizaciones Recientes (2026-08-04)

### Fix OOM en Banco (`rutas/banco.py`)
El servicio en Render se caía (OOM kill silencioso, sin log) al procesar PDFs de extracto bancario grandes en `POST /banco/pdf-a-excel` (plan starter = 512 MB compartidos con Chromium). El endpoint `async def` hacía trabajo síncrono pesado (pdfplumber + openpyxl) y bloqueaba el event loop, atascando los webhooks de WhatsApp.
- **`asyncio.to_thread`** para `extract_transactions` y `create_excel` → el event loop queda libre.
- **Estilos reutilizados** en openpyxl (`Font`/`Alignment`/`PatternFill` se crean una vez fuera del bucle, no por celda) → menor pico de RAM.
- **`_mem_info()`**: lee `VmRSS`/`VmPeak` de `/proc/self/status` y se registra en 3 puntos del request (recibe PDF, post-pdfplumber, post-Excel) para diagnosticar futuros OOM.
- No sube la RAM del plan; si los extractos siguen siendo muy grandes, conviene un plan con más memoria.

### Otros Costos — Filtrado por regional (alinea con SolicitudVehiculos)
- **OPERATIVO** ve todas las solicitudes (activas/históricas) de su regional (antes solo las propias). **ADMIN/ANALISTA/COORDINADOR/CONTROL** ven todo + dropdown opcional de regional. **FINANCIERO** sin cambios.
- Helpers nuevos en `rutas/otros_costos.py`: `_normalizar_regional`, `_aplicar_filtro_regional`, `_doc_coincide_regional`, maps `CO_A_REGIONAL`/`REGIONAL_A_BODEGA`/`BODEGA_A_REGIONAL`, `PERFILES_GLOBALES_OC`. Normalizan los 3 formatos (código CO `CO05`, ciudad `CALI`, bodega `YUMBO`) y filtran por `$or` sobre `regional_registro` + `datos_servicio.centro_distribucion` (cubre docs viejos sin `regional_registro`).
- `_scope_lectura` aplica la regional del OPERATIVO (fallback a `usuario_registro` + `logger.warning` si no tiene regional). El parámetro `regional` del dropdown sólo se aplica a `PERFILES_GLOBALES_OC` (anti-bypass vía `?regional=`).
- `_obtener_detalle`: OPERATIVO ve el detalle de cualquier solicitud de su regional. **Editar** sigue restringido al creador. Eliminados los overrides manuales de `usuario_registro` en `/historico` y `/exportar-excel`.

### Otros Costos — Causales en colección (`causales_otros_costos`)
- `GET /otros-costos/tipos-costo` ahora lee de la colección `causales_otros_costos` con auto-siembra la primera vez (mismo patrón que `clientes_otros_costos`); editable en Mongo. 14 causales por defecto (AFORO, CARGUE, DESCARGUE, DESVIO, DEVOLUCIONES, ENTREGA EN VEREDA, OTROS, PUNTO ADICIONAL, RECOLECCIONES, REQUERIMIENTO, STAND BY, TRASBORDO, TRASLADO, URGENCIA).

### Otros Costos — Simplificación del formulario y tope de valor
- **Eliminado el campo `concepto`** del modelo `CostoConcepto` (queda `tipo_costo`, `descripcion`, `valor`), la validación y las tablas. La descripción ya cumplía esa función. Datos viejos inertes en Mongo.
- **Eliminado `observaciones`** de `CrearOtroCostoRequest`/`EditarOtroCostoRequest` y del guardado/edición. (No se tocó `observaciones` del pago en `RegistrarPagoRequest`.)
- **Tope `LIMITE_VALOR_SOLICITUD = 5_000_000`**: en `_validar_solicitud` (crear y editar) se rechaza con 422 si el valor total supera $5.000.000.

## Actualizaciones Recientes (2026-08-06)

### Pedidos V3 (`rutas/pedidos.py`) — ahorro/observación, causal del sobre costo y fix de memoria

#### Ahorro y observación en edición de vehículos
- Modelo `AjusteVehiculo` + endpoint `PUT /pedidos/ajustar-totales-vehiculo`: nuevos campos `ahorro` (float, máx 5.000.000) y `observacion` (str). Se validan (`HTTPException 400` si `ahorro > 5.000.000`) y se persisten en `update_fields` de `coleccion_pedidos` por `consecutivo_vehiculo`. Son **metadata**: no participan de `costo_real`, `diferencia_flete` ni `estado`.
- Agregaciones `listar_pedidos_vehiculos` y `listar_vehiculos_completados`: exponen `ahorro`/`observacion` (`$first`) en el `$group` y en la respuesta.

#### Causal del sobre costo en fusión y división (fix del «sin definir»)
- La causal del sobre costo es el campo `Observaciones_ajustes`. **Fusión** (`fusionar-vehiculos`) y **división** (`dividir-vehiculo`) recalculaban `diferencia_flete` pero nunca seteaban la causal → los sobre costos quedaban sin causal.
- Nuevo campo `causal_sobrecosto` en `FusionVehiculosPayload` y `DividirHastaTresPayload`: si la operación genera sobre costo (`costo_real - costo_teorico > 0`) y no viene causal → **HTTP 400**; si viene, se guarda en `Observaciones_ajustes`.
- La **división** calcula todos los carros resultantes, pre-valida la causal y **sólo entonces aplica** (evita una división a medias si falla la validación).
- Nuevo `PUT /pedidos/asignar-causal-completado` (modelo `AsignarCausalCompletadoPayload`): setea `Observaciones_ajustes` (+`usuario_causal`/`fecha_causal`) en `pedidos_completados` por `consecutivo_vehiculo`, para arreglar históricos.

#### Excel de PedidosCompletados reestructurado (`GET /pedidos/exportar-completados`)
- Antes: `pd.DataFrame(docs)` sobre `find()` → volcado crudo con nombres snake_case.
- Ahora: **una sola hoja** con **una fila por pedido/planilla** (query plana, sin `$group`), nombres legibles y primera columna **Fecha** en `DD/MM/AAAA`. Incluye **Planilla** (`planilla_siscore`) y **Destinatario (Ubicación Descargue)**; los totales del vehículo (flete, sobre costo, causal, ahorro) se repiten por pedido etiquetados «(vehículo)». Columna «Causal del sobre costo» = `Sin causal` cuando hay sobre costo sin causal.

#### Fix de memoria/cuelgue con rangos largos (6+ meses)
- Las agregaciones con `$sort` superaban el límite de **32 MB** de MongoDB → `OperationFailure` **code 292** (`QueryExceededMemoryLimitNoDiskUseAllowed`), porque el `$group` arrastraba `pedidos: $$ROOT` (docs completos).
- **`$push` slim** en `listar-vehiculo-completados` y `exportar-completados`: sólo los ~11 campos del detalle en vez de `$$ROOT` → **5,6× menos datos** (18 MB → 3,3 MB a 6 meses) y **6× más rápido**.
- **`allowDiskUse=True`** en las 4 agregaciones (`listar_pedidos_vehiculos`, `listar-vehiculo-completados`, `exportar-completados` y el agregado interno de listado por destinatarios) → Mongo usa disco y nunca falla por el tope de memoria.
- **`asyncio.to_thread`** en `listar-vehiculo-completados` → la agregación bloqueante no cuelga el event loop (mismo patrón que el fix OOM de `banco.py`).

### Solicitud de Vehículos — Devolución de planilla al operativo (`PUT /siscore/actualizar-estado-planilla`)
Hasta ahora COORDINADOR/CONTROL solo podían **Aprobar**; no tenían cómo decirle al operativo que corrija algo, así que la planilla quedaba «trabada» en `REQUIERE_APROBACION_COORDINADOR`/`REQUIERE_APROBACION_CONTROL` sin feedback. Ahora se puede **Devolver**:
- El modelo `ActualizarEstadoPlanillaRequest` suma `motivo_devolucion: Optional[str]`. Cuando se vuelve a `CREADO` **con motivo**, el endpoint persiste `motivo_devolucion`, `devuelto_por` (`aprobado_por`) y `fecha_devolucion`, y deja en `historial_cambios` una entrada con `accion="devolucion"` + `motivo` (en vez del `cambio_estado` genérico). El flujo existente de volver a `CREADO` sin motivo (reapertura de ADMIN/ANALISTA) se mantiene intacto.
- Nueva función **`_notificar_devolucion_operativo(doc, motivo)`**: WhatsApp al `usuario_registro` (resuelto en `baseusuarios`) con la plantilla **`devolucion_planilla`** (`es_CO`, 3 vars: nombre, consecutivo, motivo truncado a 200 car.). Fire-and-forget (solo log). ⚠️ Requiere crear/aprobar la plantilla `devolucion_planilla` en Meta Business Manager; mientras no exista, el WhatsApp falla en silencio y la devolución igual se completa (el motivo queda visible en la app).
- La devolución no dispara las notificaciones a analistas ni de solicitud de autorización (ésas solo aplican al *salir* de `CREADO`).

## Actualizaciones Recientes (2026-08-12)

### Otros Costos — Notificaciones WhatsApp a los actores del flujo

Cada transición del flujo ahora dispara un WhatsApp al actor que debe actuar a continuación (o al creador en los hitos), para que las solicitudes no se estanquen esperando a que alguien abra la app. Patrón idéntico al de SolicitudVehiculos: helpers `_notificar_*` que resuelven celular y nombre en `baseusuarios` y disparan `enviar_template_sync` (de `Funciones/whatsapp_utils_integra`) **fire-and-forget** (si Meta falla o la plantilla no existe, solo queda en log y la acción del flujo igual se completa). Se disparan con `asyncio.to_thread` para no bloquear el event loop.

| Endpoint | Transición | Notifica a | Plantilla |
|----------|-----------|------------|-----------|
| `/enviar-aprobacion` y `/editar`(enviar) | →`pendiente_aprobacion` | COORDINADOR y CONTROL (solo CONTROL si valor > $500.000) | `oc_solicitud_aprobacion` |
| `/aprobar` | →`aprobado` | ANALISTA | `oc_para_tramite` |
| `/marcar-tramite-vulcano` | tramite→`ok` | FINANCIERO | `oc_para_pago` |
| `/registrar-pago` | →`pagado` | OPERATIVO creador | `oc_pago_realizado` |
| `/devolver` | →`devuelto` | OPERATIVO creador | `oc_devuelta` |
| `/rechazar` | →`rechazado` | OPERATIVO creador | `oc_rechazada_anulada` |
| `/anular` | →`anulado` | OPERATIVO creador | `oc_rechazada_anulada` |

**Alcance**: el OPERATIVO creador recibe WhatsApp **solo en hitos clave** (devuelta, pagada, rechazada, anulada); no se le notifica al aprobar ni al marcar trámite OK (lo ve en la app). `/marcar-tramite-vulcano` solo notifica al pasar a `ok` (no al revertir a `pendiente`).

**Plantillas a crear/aprobar en Meta Business Manager** (idioma `es_CO`, 6 en total). Variables en orden (se pasan en `body_params`):

1. **`oc_solicitud_aprobacion`** (→ COORDINADOR/CONTROL): `Hola {{1}}, tienes una solicitud de Otros Costos pendiente de aprobación: {{2}}. Valor: ${{3}}. Revísala en integrApp.` — `{{1}}` nombre · `{{2}}` consecutivo · `{{3}}` valor.
2. **`oc_para_tramite`** (→ ANALISTA): `Hola {{1}}, la solicitud de Otros Costos {{2}} fue aprobada y requiere tu trámite en Vulcano. Valor: ${{3}}.` — `{{1}}` nombre · `{{2}}` consecutivo · `{{3}}` valor.
3. **`oc_para_pago`** (→ FINANCIERO): `Hola {{1}}, la solicitud de Otros Costos {{2}} está lista para pagar. Valor: ${{3}}.` — `{{1}}` nombre · `{{2}}` consecutivo · `{{3}}` valor.
4. **`oc_pago_realizado`** (→ creador): `Hola {{1}}, tu solicitud de Otros Costos {{2}} fue pagada. Valor: ${{3}}.` — `{{1}}` nombre · `{{2}}` consecutivo · `{{3}}` valor.
5. **`oc_devuelta`** (→ creador): `Hola {{1}}, tu solicitud de Otros Costos {{2}} fue devuelta. Motivo: {{3}}. Corrígela y reenvía en integrApp.` — `{{1}}` nombre · `{{2}}` consecutivo · `{{3}}` motivo (≤200 car.).
6. **`oc_rechazada_anulada`** (→ creador): `Hola {{1}}, tu solicitud de Otros Costos {{2}} fue {{3}}. Motivo: {{4}}.` — `{{1}}` nombre · `{{2}}` consecutivo · `{{3}}` la palabra `rechazada` o `anulada` · `{{4}}` motivo.

El valor se formatea en COP con punto de miles (`320.000`). Requiere `WHATSAPP_API_TOKEN` y `WHATSAPP_PHONE_NUMBER_ID` (las mismas vars que SolicitudVehiculos). Mientras las plantillas no estén aprobadas, los logs mostrarán `[NOTIF OC] WhatsApp NO enviado … revisar plantilla …` y el flujo seguirá funcionando. **Archivo**: `rutas/otros_costos.py`.

## Actualizaciones Recientes (2026-09-11)

### SolicitudVehiculos — Bloqueo por municipio restringido (activable por .env)

**Variable de entorno**: `VALIDAR_MUNICIPIOS_RESTRINGIDOS` (valores que la ACTIVAN: `SI`, `TRUE`, `1`, `ON`; ausente o cualquier otra cosa = desactivado, el sistema queda exactamente como antes del cambio).

**Regla**: una planilla de regional **FUNZA** o **JUAN MINA/BARRANQUILLA** cuyo campo Municipio tenga **VARIOS municipios mezclados** y uno de ellos sea **BOGOTA** (caso FUNZA) o **BARRANQUILLA** (caso JUAN MINA) **no puede quedar en PREAPROBADO**: pasa a `REQUIERE_APROBACION_COORDINADOR` (aprueban COORDINADOR, CONTROL o ADMIN — cualquiera de los dos), igual que cuando el flete excede el teórico. Municipio único (aunque sea el restringido) NO bloquea. Si además hay sobrecosto >7%, gana el estado más restrictivo (`REQUIERE_APROBACION_CONTROL`).

**Pares configurados** (`PARES_REGIONAL_MUNICIPIO`): `FUNZA→BOGOTA`, `JUAN MINA→BARRANQUILLA`, `BARRANQUILLA→BARRANQUILLA`. La regional se toma del campo `regional` del documento (para OPERATIVO ya viene como bodega: JUAN MINA) con fallback al prefijo del `consecutivo`. Municipios desde `municipios_con_pedidos` (o `municipios_destino_lista`); comparación normalizada (sin acentos: BOGOTÁ = BOGOTA).

**Aplicación (backend, `siscore_consultas.py` — el frontend recibe la config y replica la regla para UX)**:
- `guardar-busqueda`: al guardar planilla nueva y al re-consultar una existente (si el estado resultante es PREAPROBADO y aplica la regla → COORDINADOR).
- `actualizar-estado-planilla`: al "Enviar" desde CREADO — muta `request.estado` ANTES del historial/notificaciones para que el aviso WhatsApp al COORDINADOR dispare con el estado real.
- `actualizar-planilla-pedidos`: la edición no puede dejar la planilla en PREAPROBADO si aplica la regla.
- `GET /siscore/config-municipios-restringidos`: devuelve `{activo, pares}` — el frontend lo consulta al cargar la página (fire-and-forget, default inactivo), así **prender/apagar la variable en Render surte efecto sin re-desplegar el frontend**.
- Log de auditoría `[BLOQUEO MUNICIPIO]` en cada punto.
- Frontend: helper `requiereAutorizacionMunicipio` aplicado en `determinarEstado`, `calcularEstadoPorValores` y los 2 cálculos de estado del modal de edición. La fila queda ámbar con badge COORDINADOR automáticamente (mismo estilo del sobrecosto).

### Pedidos — `cargar-numeros-pedido` acepta el MISMO Excel de Importar Vulcano (SV)

`POST /pedidos/cargar-numeros-pedido` ahora acepta el mismo archivo que `POST /siscore/importar-vulcano` (mismos dos campos). Cambios en `rutas/pedidos.py`:
- **Alias de columnas alineados**: además de `pedido`/`n° pedido`/`n. pedido`/`consecutivo`, ahora también `no. pedido`, `numero_pedido` y `consecutivo integrapp` (SV mapeaba `NO._PEDIDO`/`NUMERO_PEDIDO`/`CONSECUTIVO_INTEGRAPP` y en Pedidos fallaban).
- **Normalización de encabezados tolerante**: `strip + lower + colapsar espacios` ("No.  Pedido" funciona).
- **Validación de extensión** con 400 claro (`.xlsx`/`.xls`, engine explícito `openpyxl`/`xlrd`) igual que SV; antes `pd.read_excel` sin engine fallaba con error genérico.
- **`xlrd==2.0.1` agregado a `requirements.txt`** (SV ya usaba `engine='xlrd'` pero la dependencia no estaba — los `.xls` fallaban en ambos).
- Frontend: `accept=".xlsx,.xls"` en `importarPedidosVulcano.tsx` (era `.xlsm` incluido, que el backend nunca aceptó bien).
- ⚠️ Ambos módulos comparten el FORMATO de consecutivo (`REGIONAL-YYYYMMDD-N`) pero escriben colecciones distintas (`pedidos` vs `pedidos_medical`): el mismo archivo sirve en ambos, cada uno actualiza lo suyo. En Pedidos sólo aplican filas cuyo consecutivo esté en estado `AUTORIZADO`.

### SolicitudVehiculos — Autorización con perfil REAL en `actualizar-estado-planilla`

Hasta ahora el control de quién aprueba/devuelve una planilla vivía **solo en el frontend**; el backend aceptaba cualquier `estado` + `aprobado_por` sin validar. Desde 2026-09-11 el endpoint resuelve el usuario (`aprobado_por`) en `baseusuarios` y autoriza cada transición con el **perfil real** (mismo patrón que `otros_costos._resolver_usuario`).

- **Helper `_resolver_usuario_estado`** (`siscore_consultas.py`): 401 si falta/no existe el usuario, 403 si está inactivo; devuelve el `perfil` real.
- **Reglas** (espejo del frontend; desde 2026-09-17 el ANALISTA vuelve a aprobar, pero SOLO PREAPROBADO → APROBADO — las que no requieren autorización):
  | Transición | Perfiles permitidos |
  |------------|---------------------|
  | `→ APROBADO` desde `PREAPROBADO` | ADMIN, CONTROL, COORDINADOR, **ANALISTA** |
  | `→ APROBADO` desde `REQUIERE_APROBACION_COORDINADOR` (≤7%) | ADMIN, CONTROL, COORDINADOR |
  | `→ APROBADO` desde `REQUIERE_APROBACION_CONTROL` (>7%) | ADMIN, CONTROL |
  | `→ CREADO` **con** motivo (devolución/rechazo) | ADMIN, CONTROL, COORDINADOR |
  | `→ CREADO` **sin** motivo (reapertura) | ADMIN, ANALISTA |
  | `→ PREAPROBADO` / `REQUIERE_APROBACION_*` (flujo Enviar) | ADMIN, OPERATIVO |
- El frontend ahora muestra el `detail` real del 403/404 (helper `mostrarErrorEstado`) en vez del genérico "falló en BD".
- ⚠️ Sigue siendo **identidad declarada** (no hay token/password en el flujo): evita que un perfil use la API para acciones de otro, pero no impersonación deliberada. El resto de endpoints de `/siscore` sigue sin validación de perfiles.

## Actualizaciones Recientes (2026-09-16)

### Histórico de Pedidos — hoja «Detalle por Pedido» en el Excel (`POST /siscore/historico/exportar-excel`)

El Excel ahora tiene 2 hojas: la de siempre (una fila por planilla) y la nueva **«Detalle por Pedido»** con **UNA FILA POR PEDIDO VULCANO** (el negocio, no la guía de Siscore): **Consecutivo Final** (`consecutivo` del doc raíz — al que quedan amarrados todos los carros de una fusión) + **Consecutivo Original** (el del carro, vía `_consecutivo_original`; iguales en no fusionadas) + Planilla + **Pedido Vulcano** (el `pedido_vulcano` de cada carro en `fusion_info.datos_originales`; el del doc en no fusionadas) + **Cliente** (`cliente_origen` del carro) + Piezas + Peso + **Costo Asignado** — cuánto terminó costando ese pedido Vulcano.

- **Reparto del costo, suma exacta**: en una fusión, `_repartir_flete` reparte el `total_solicitado` entre los carros por piezas (misma política que `_expandir_doc_a_filas` y que el indicador de costo-operación); cada carro entrega su flete a su pedido Vulcano. Carro sin pedido Vulcano → fila con «-» (conserva su costo). Carro con varios pedidos concatenados (docs viejos) → una fila por pedido, flete equitativo y piezas/peso sólo en la primera.
- **Fecha Creación** en ambas hojas (2026-09-16, a pedido del usuario): columna «Fecha Creación» en la hoja 1 (junto a «Fecha Preaprobado») y en la hoja 2 (tras los consecutivos). Es la `fecha_creacion` del doc; en la hoja 2 la del carro original (`datos_originales[].fecha_creacion`) con fallback a la del raíz. Formato `YYYY-MM-DD HH:MM` (UTC, igual que las demás fechas del Excel).
- **Sin `registros_detalle`** (docs viejos): una fila por pedido del campo `codigo_pedido` (separadores `,`/`;`), cliente del doc y reparto equitativo del flete.
- Fila TOTALES al final, auto-filtro y freeze panes. El request/respuesta no cambian (misma descarga con una hoja más); el frontend no se tocó.

## Actualizaciones Recientes (2026-10-29)

### Histórico de Pedidos — hoja «Detalle por Guía» (3.ª hoja) en el Excel

El Excel de `POST /siscore/historico/exportar-excel` ahora tiene 3 hojas: la nueva **«Detalle por Guía»** baja un nivel más que «Detalle por Pedido» — **UNA FILA POR GUÍA de Siscore** con el costo que tuvo esa guía dentro del vehículo. Columnas: Consecutivo Final, Consecutivo Original, Planilla, Pedido Vulcano (del carro), **Guía**, Cliente, Destinatario, Municipio Destino, Piezas, Peso y **Costo Asignado**.

- **Reparto**: el costo que la hoja 2 asigna a cada carro se reparte entre las guías de ese carro **proporcionalmente a sus piezas** (mismo `_repartir_flete`) → la suma de las guías de un carro es EXACTAMENTE su costo asignado, y la del total el `total_solicitado`. Fila TOTALES al final.
- **Fuente de las guías**: `registros_detalle` del carro (los originales de una fusión también lo conservan). **Docs viejos sin detalle** (anteriores al 2026-06-19): guías del campo `codigo_pedido` (separadores `,`/`;`) con reparto equitativo. Carro sin guías → una fila `-` que conserva su costo (los totales siempre cuadran).
- **Refactor**: la derivación de carros de la hoja 2 se extrajo a `_derivar_carros(doc)` (helper local del endpoint), ahora compartida por ambas hojas.
- Tests: `tests/test_historico_excel_detalle_guia.py` (suma exacta, fallback docs viejos, carro sin guías, coherencia hoja 2 ↔ hoja 3). Sólo backend; el frontend no cambió (misma descarga, una hoja más).

## Actualizaciones Recientes (2026-09-17)

### SolicitudVehiculos — ANALISTA vuelve a aprobar PREAPROBADO → APROBADO

El ANALISTA recupera la aprobación, pero **solo sobre planillas PREAPROBADAS** (las que NO requieren autorización: sin sobrecosto). Sigue sin poder aprobar `REQUIERE_APROBACION_COORDINADOR` ni `REQUIERE_APROBACION_CONTROL`.

- **`rutas/siscore_consultas.py`**: nueva constante `PERFILES_APROBAR_PREAPROBADO = {ADMIN, CONTROL, COORDINADOR, ANALISTA}`. En `actualizar-estado-planilla`, cuando el objetivo es `APROBADO` se elige el conjunto según el `estado_anterior`: desde `PREAPROBADO` entra el ANALISTA; desde `REQUIERE_APROBACION_COORDINADOR` y `REQUIERE_APROBACION_CONTROL` quedan las reglas de siempre (el >7% sigue siendo solo ADMIN/CONTROL). Mensajes 403 diferenciados.
- **Frontend** (`SolicitudVehiculos/page.tsx`): `puedeAprobarPlanilla` deja pasar al ANALISTA solo en `PREAPROBADO` (Swal informativo si intenta una con sobrecosto); el botón de aprobar individual y el **Aprobar masivo** (que de por sí solo toca PREAPROBADO) incluyen al ANALISTA.

## Actualizaciones Recientes (2026-08-28)

### Otros Costos — Adjuntos (soportes) en Google Cloud Storage

- `POST /otros-costos/crear` y `PUT /otros-costos/editar` pasaron de JSON a **multipart/form-data**: campo `payload` (string JSON del modelo anterior) + `archivos: List[UploadFile]` (opcional). Únicos consumidores: `crearSolicitud`/`editarSolicitud` del frontend.
- **Hasta 10 adjuntos por solicitud** (tope total: existentes + nuevos), 10 MB por archivo, tipos `image/jpeg, image/jpg, image/png, application/pdf`. Validación ANTES de insertar en Mongo (422).
- **Optimización** (patrón `rutas/vehiculos.py`): imágenes → WEBP con Pillow (thumbnail LANCZOS máx 1200×800, quality 75); PDF tal cual. Subidas con `asyncio.to_thread` (no bloquean el event loop). Bucket `integrapp`, carpeta `OtrosCostos/{CONSECUTIVO}/{AAAA-MM-DD}/{uuid8}_{nombre}.{webp|pdf}`; con rollback de blobs si falla a mitad de tanda.
- En Mongo solo queda `adjuntos: [{nombre, url, content_type, tamano, subido_por, fecha}]` (`tamano` = original). Al editar se acumulan y se agrega un movimiento de acción `adjuntos`. El campo viaja solo al histórico (`_mover_documento` mueve el doc completo). Helpers: `_validar_adjuntos`, `_optimizar_imagen_oc`, `_subir_adjunto_gcs`, `_nombre_adjunto_bucket`, `_subir_adjuntos`, `_eliminar_blob_oc`, `_parsear_payload_adjuntos`.

### Nuevo módulo: Cuentas por Placa (`rutas/cuentas_placa.py`)

Catálogo de datos bancarios/conductor por placa, **scoped por regional**, para autollenar la sección bancaria del formulario de Otros Costos al digitar la placa. Router `/cuentas-placa`; **importa helpers de otros_costos** (`_resolver_usuario`, `_requiere`, `_normalizar_regional`, `BANCOS_OTROS_COSTOS_DEFAULT`, `TIPOS_CUENTA`, `CO_A_REGIONAL`) — un solo origen de bancos/tipos.

- **Colección `cuentas_por_placa`**: `{placa, nombre_conductor, telefono (OBLIGATORIO, 7-15 dígitos), nombre_beneficiario, cedula, banco, tipo_cuenta, numero_cuenta, regional (código CO), regional_info, creado_por, actualizado_por, created_at, updated_at}`. Índice unique `(placa, regional)`.
- **Placa**: `^[A-Z0-9]{4,6}$` (máx 6, sin espacios/guiones/símbolos), validada en frontend y backend.
- **Perfiles**: ADMIN, OPERATIVO y DESPACHADOR. Los regionales quedan SIEMPRE en su regional (derivada de `baseusuarios`); ADMIN opera cualquier regional.
- **Endpoints**: `GET /` (listado paginado + búsqueda placa), `GET /catalogos` (bancos/tipos/regionales por bodega), `GET /por-placa` (lookup de autollenado; scope regional del usuario; múltiples coincidencias → no sugiere), `POST /crear`, `PUT /editar` (regional no editable), `DELETE /eliminar`, `POST /importar-excel` (**solo ADMIN**: regional destino por Form, **upsert** por `(placa, regional)` con `$setOnInsert`, errores por fila sin abortar — patrón `/importar-pago`), `GET /plantilla` (xlsx con 8 columnas + hoja de valores válidos), `GET /exportar-excel`.
- Columnas del Excel: `PLACA · NOMBRE CONDUCTOR · TELEFONO · NOMBRE BENEFICIARIO · CEDULA · BANCO · TIPO DE CUENTA · NUMERO CUENTA` (cabeceras tolerantes a acentos/variantes).
- **Autollenado en Otros Costos** (frontend): al salir del campo Placa consulta `/por-placa` y llena SOLO campos vacíos (banco, tipo_cuenta, numero_cuenta, cedula_titular, nombre_titular ← nombre_beneficiario, conductor.nombre/telefono). Nunca pisa lo digitado.

### Otros Costos — Pago manual con valor/observaciones y WhatsApp al conductor

- `POST /registrar-pago` acepta **`valor_despues_retenciones`** (opcional, > 0) y ahora setea top-level `Referencia_bancaria`/`valor_despues_retenciones` igual que `/importar-pago` (histórico uniforme en ambas vías). El frontend captura referencia, valor tras retenciones y observaciones en el modal de pago.
- **WhatsApp al CONDUCTOR** al registrar el pago (manual y archivo bancario): helper `_notificar_pago_conductor(doc)` con `_normalizar_celular_co(doc.conductor.telefono)`, fire-and-forget junto a `_notificar_pago` (que avisa al creador). Plantilla Meta **`oc_pago_conductor`** (`es_CO`, 6 vars):

  ```
  Hola {{1}},
  Te informamos que se registró el pago de costos adicionales en tu manifiesto de la solicitud {{2}}

  Manifiesto {{3}}

  Por un valor de: {{4}}

  Valor tras retenciones: {{5}}.

  Observaciones: {{6}}.

  Este mensaje es informativo, no responder
  ```

  `{{1}}` nombre conductor · `{{2}}` consecutivo · `{{3}}` manifiesto · `{{4}}` valor total (`$385.000`, el `$` lo manda el backend) · `{{5}}` valor tras retenciones (`$372.450`) o `No registrado` · `{{6}}` observaciones o `Ninguna`. Requiere aprobación en Meta; sin teléfono del conductor solo queda en log y el pago se completa igual.

## Actualizaciones Recientes (2026-10-02)

### Otros Costos — Alcance de aprobación por cliente (COORDINADOR/CONTROL)

Antes cualquier COORDINADOR/CONTROL aprobaba solicitudes de TODOS los clientes y el WhatsApp de aprobación les llegaba a todos. Ahora el campo **`clientes_aprobacion`** de `baseusuarios` limita a qué clientes puede **aprobar, devolver (desde pendiente), rechazar, ver y recibir notificaciones** un COORDINADOR o CONTROL:

- **`[]`/ausente (o `["TODOS"]`) = TODOS los clientes** (canónico; comportamiento histórico, retrocompatible — los usuarios actuales no requieren migración).
- **Lista de clientes** (ej: `["FRESENIUS KABI", "DAVITA"]`) = sólo esos. ADMIN y el resto de perfiles nunca se restringen.
- ⚠️ NO es el campo `clientes` (acceso a portales KABI/MEDICAL_CARE): es un campo propio, validado contra el catálogo `clientes_otros_costos`.

**Backend** (`rutas/otros_costos.py`):
- `_resolver_usuario` ahora devuelve `clientes_aprobacion`. Helpers: `_alcance_aprobacion`, `_cliente_en_alcance`, `_denegar_fuera_de_alcance` (403 claro), `_filtro_clientes_alcance` (regex anclada insensible a acentos/mayúsculas sobre `datos_servicio.cliente`). Normalización compartida `Funciones/utilidades_texto.norm_cliente_oc` (NFKD → sin acentos → upper → espacios colapsados), usada también por `baseusuarios.py` al escribir.
- **Lectura**: `_scope_lectura` inyecta el filtro por cliente para COORDINADOR/CONTROL en activos (`$and` con la bandeja) e histórico → `GET /`, `/historico`, `/pagables` y `/exportar-excel` heredan el alcance.
- **Acciones**: checks en `_obtener_y_validar_aprobacion` (aprobar), `/devolver` (sólo desde `pendiente_aprobacion`) y `/rechazar` (mismas reglas que aprobar; ADMIN pasa siempre).
- **Notificaciones**: `_enviar_a_perfil` acepta `cliente` opcional y filtra por alcance; si NADIE tiene ese cliente → fallback a los de alcance TODOS + `logger.warning` (ninguna solicitud queda huérfana). `_notificar_envio_aprobacion` pasa el cliente de la solicitud. Las notificaciones a ANALISTA/FINANCIERO no cambian.
- **`GET /otros-costos/mi-alcance?usuario=`**: `{perfil, todos, clientes}` para el chip del frontend.

**Backend** (`rutas/baseusuarios.py`): `modelo_usuario` expone `clientes_aprobacion`; `PATCH /{id}/clientes-aprobacion` normaliza (canónico `[]` = TODOS) y valida contra `clientes_otros_costos` (422 si un cliente no existe).

**Frontend**: GestionUsuarios — columna "Alcance OC" (sólo filas COORDINADOR/CONTROL; ámbar cuando está restringido) con modal de checkboxes del catálogo + opción TODOS (`actualizarClientesAprobacion`). OtrosCostos — chip "Alcance: …" junto a Buscar para coordinadores/control restringidos; los botones no se ocultan (el listado ya filtra y el 403 se muestra legible vía `extraerErrorApi`). Requiere deploy de backend y frontend.

## Actualizaciones Recientes (2026-09-23)

### Histórico — nombres legibles de los actores en `GET /siscore/historico`

El modal de detalle de `/HistoricoPedidos` ahora muestra la **trazabilidad del flujo** de cada consecutivo (quién registró, quién aprobó, etc.), pero los documentos guardan **usernames** (`usuario_registro`, `aprobado_por`, …). Para que el frontend muestre **nombre y apellido**, `obtener_historico` (`rutas/siscore_consultas.py`) resuelve los usuarios al responder:

- Recolecta los usernames de los 6 campos de actor (`usuario_registro`, `usuario_solicitud_autorizacion`, `usuario_modificacion`, `aprobado_por`, `devuelto_por`, `usuario_pedido_vulcano`) + el `usuario` de cada entrada de `historial_cambios`, de todos los docs del resultado.
- Una sola consulta `$in` a `baseusuarios` (mismo patrón que el Excel histórico) y agrega a cada doc los campos **`*_nombre`** (ej: `aprobado_por_nombre`, `usuario_registro_nombre`) y a cada entrada del historial el campo `usuario_nombre`.
- Si el username no existe en `baseusuarios`, el campo `*_nombre` queda con el username tal cual (fallback, no rompe). Sólo cambia la respuesta de `/historico`; nada se escribe en Mongo.

### Trazabilidad con nombres también en `GET /siscore/obtener-resultados-recientes` (mismo día)

El modal «Editar/Ver Planilla» de SolicitudVehiculos también muestra la trazabilidad, así que la resolución de nombres se extrajo a un helper compartido:

- **`_resolver_nombres_trazabilidad(docs)`** (module-level, junto a los endpoints de histórico): enriquece in-place una lista de docs de planilla con `<campo>_nombre` para los 6 campos de actor de `_CAMPOS_USUARIO_TRAZABILIDAD` y `usuario_nombre` en cada entrada de `historial_cambios`. Una sola consulta `$in` a `baseusuarios`; fallback al username si no existe; no escribe en Mongo.
- Lo usan `GET /historico` y **`GET /obtener-resultados-recientes`** (pedidos_medical, rama activa). En este último se aplica después del `find` y antes de serializar.

### `GET /siscore/nombres-usuarios` — mapa username → nombre para el frontend

Los usuarios no quieren ver usernames sino **nombres de personas**. Aunque `/historico` y `/obtener-resultados-recientes` ya devuelven `*_nombre`, quedaban huecos: el aviso de fila «⚠️ Devuelta por …» de SolicitudVehiculos y el estado local recién actualizado (aprobar/devolver actualiza el doc en el frontend y los `*_nombre` aún no existen hasta el próximo fetch).

- Nuevo endpoint que devuelve `{USUARIO_UPPER: nombre}` de `baseusuarios` (projection sólo `usuario`+`nombre`; no expone correo/celular como sí hace `GET /baseusuarios/`).
- Los frontends de SolicitudVehiculos e HistóricoPedidos lo consultan **una vez al montar** y resuelven con el helper `nombrePersona(valor)`: prioriza el `*_nombre` del backend, luego el mapa local, y como último recurso deja el valor tal cual. Aplica a la trazabilidad del modal, al historial de cambios y al aviso «Devuelta por» de las filas.

## Actualizaciones Recientes (2026-10-09)

### Pedidos — FIX: división de vehículos atómica + totales físicos sincronizados

**Problema** (detectado en `CELTA-20261006-M-2026106-EJE CAFETERO-1/1B` al 199% de % uso): `dividir-vehiculo` movía los docs hacia el carro B/C/D (paso 6) y recién después recalculaba por carro (paso 9, `_calc`). Si `_calc` fallaba —p.ej. **tarifa faltante para el tipo resultante**— la división quedaba "a medias": los docs ya movidos (con carro B creado) pero **los totales del vehículo sin repartir** — tanto el carro A como el B conservaban el `total_kilos_vehiculo`/`total_cajas_vehiculo` ORIGINALES → columna «Kg Reales» inflada y % uso absurdo (8937 kg ÷ tope TURBO 4500 = 199%). El flujo de "completar" mueve los docs tal cual, así que el estado roto viajaba a `pedidos_completados` sin salida de reparación por UI (Editar vehículo no tocaba esos campos).

**Fix**:
- **`dividir-vehiculo` atómico** (`rutas/pedidos.py`): todo write se registra (`movidos`, `split_originales`, `clones_insertados`) y la ejecución (movimientos, splits, recálculo, `_apply`) va envuelta en `try/except` con `_rollback()`: borra los clones del split, restaura los valores originales del doc fuente (kilos/cajas/flete) y devuelve los docs movidos a A con su CI/CP y destino originales. Cualquier 400/500 deja la BD exactamente como estaba.
- **`ajustar-totales-vehiculo` sincroniza los totales físicos**: ahora también escribe `total_kilos_vehiculo` y `total_cajas_vehiculo` como la **suma de los docs** del vehículo (mismo invariante que la carga, la fusión y la división) → un carro con totales viejos se repara desde «Editar vehículo» con sólo guardar.
- **Reparación de datos (2026-10-09, ya aplicada en prod)**: escaneo de `pedidos` + `pedidos_completados` por vehículos cuyo `total_kilos_vehiculo`/`total_cajas_vehiculo` no coincidiera con la suma de sus docs → **46 vehículos corregidos** (todos en `pedidos_completados`, familias divididas de CELTA/FUNZA entre 2025-10 y 2026-10; 0 en activos). Before-state en `repair_backup_totales_2026-10-09.json`. Los kg RUNT (`total_kilos_vehiculo_sicetac`, que pueden diferir de los físicos por diseño) NO se tocaron.
- **Tests**: `tests/test_dividir_vehiculo_atomico.py` (rollback de movimiento, rollback de split por kilos, y división exitosa repartiendo totales). Suite completa: 711 OK.

## Actualizaciones Recientes (2026-10-08)

### Otros Costos — Excel del histórico: una fila por concepto + columna Proveedor

`POST /otros-costos/exportar-excel` ya no concatena los tipos de costo en una sola celda (`"AFORO, DESCARGUE"`). Ahora cada solicitud se expande en **una fila POR CONCEPTO de costo** (ej: `BUCARAMANGA-OC-20260930-0001` con AFORO y DESCARGUE → 2 filas), con las columnas nuevas **«Tipo de Costo»** (individual), **«Proveedor»** (el del concepto; vacío en docs anteriores al campo o conceptos sin proveedor) y **«Valor»** (el valor de ese concepto, sumable — se eliminó «Valor Total»). **«Valor Despues Retenciones»** (dato de la solicitud) va **solo en la primera fila del grupo** para no duplicarlo al sumar. Solicitudes sin conceptos generan una fila con el tipo vacío (como antes). Sólo backend; el frontend no cambió. PENDIENTE deploy.

## Actualizaciones Recientes (2026-10-07)

### Otros Costos — campo «Proveedor» por concepto de costo

Campo **`proveedor`** en **cada concepto de costo** del formulario «Nueva solicitud» (dropdown), para identificar quién presta el servicio (p. ej. ALL CARGO, operativo propio, etc.). **Opcional en general, pero OBLIGATORIO cuando el tipo de costo es `CARGUE` o `DESCARGUE`** (cargues y descargues: siempre debe ir una opción; `TIPOS_COSTO_REQUIEREN_PROVEEDOR`).

- **Catálogo**: colección **`proveedores_otros_costos`**, mismo patrón que `clientes_otros_costos`/`causales_otros_costos`. `GET /otros-costos/proveedores` **auto-siembra** `PROVEEDORES_OTROS_COSTOS_DEFAULT = [OTROS, ALL CARGO, OPERATIVO]` la primera vez; desde entonces es **editable directamente en Mongo** (documentos `{ "nombre": "..." }`) — así se agregan más proveedores sin tocar código ni re-desplegar.
- **Modelo**: `CostoConcepto.proveedor: str = ""` (normalizado a MAYÚSCULAS con `_norm_upper`). Viaja dentro del array `costos` → al histórico con el doc completo (`_mover_documento`). La exigencia CARGUE/DESCARGUE se valida en `_validar_solicitud` (422) para crear y editar.
- **Frontend** (`OtrosCostosP`): dropdown «Proveedor» en cada fila de concepto (columna nueva en `OC-costRow`, grilla a 5 columnas), con asterisco y borde rojo cuando el tipo lo exige y está vacío; validación espejo en `validarForm`; columna «Proveedor» en la tabla de conceptos del modal de detalle. Nuevo `getProveedores` en `otrosCostos.tsx`. Requiere deploy de backend y frontend.

## Actualizaciones Recientes (2026-10-13)

### Otros Costos — campo «OC del proveedor» (`oc_proveedor`)

Campo **`oc_proveedor`** (orden de compra del proveedor) por concepto de costo, **opcional**, que sólo aparece en el formulario cuando el concepto tiene `proveedor` diligenciado. Guarda la OC que emite el negocio para pagarle a ese proveedor.

- **Modelo**: `CostoConcepto.oc_proveedor: str = ""` (normalizado a MAYÚSCULAS). Viaja en el array `costos` → al histórico con el doc completo (`_mover_documento`); se persiste solo en crear/editar vía `model_dump()` (sin cambios adicionales).
- **Excel histórico** (`/exportar-excel`): columna nueva **«OC Proveedor»** junto a «Proveedor» en la fila por concepto (vacía en docs anteriores al campo).
- **Frontend** (`OtrosCostosP`): input «OC del proveedor ({PROVEEDOR})» a ancho completo debajo de la fila del concepto, visible sólo con proveedor lleno (mayúsculas, máx 50 car.); columna «OC Proveedor» en la tabla de conceptos del modal de detalle. Docs viejos lo muestran como `-`. Requiere deploy de backend y frontend.

## Actualizaciones Recientes (2026-11-10)

### Indicadores — segmento «Pendientes»: guías en curso FUERA del % OT

Cambio de criterio en `_calcular_ot_filas` (`rutas/indicadores_cliente.py`): las guías
**EN CURSO (sin fecha de entrega) ya NO se juzgan contra HOY** (antes: sin vencer →
Cumplieron, vencidas → No cumplieron). Ahora van a DOS segmentos nuevos —
**Pendientes** (aún dentro de cita/promesa) y **Pendientes vencidas** (ya pasó sin
entrega) — y quedan **excluidas del % OT**. Las en curso CON novedad (reporte de
Siscore o justificación de /NovedadesOT) siguen auto-cumpliendo («Con novedad») —
la precedencia la resuelven los consumidores (novedad > pendiente > ot).

- **Campos por fila**: `ot_pendiente` (bool), `ot_pendiente_vencida` (bool, vs
  `cita or fecha_promesa` < HOY) y `ot = None` para las en curso.
- **`_serie_ot`**: buckets con claves nuevas `pendientes` / `pendientesVencidas`;
  `evaluables` (= cumplieron + noCumplieron + conNovedad) NO las incluye.
- **Resumen de `/guias`**: `ot_pendientes` y `ot_pendientes_vencidas`; el `ot_pct`
  no cambia de fórmula (los pendientes ya no aportan ot 1/0).
- **`/consulta-guia`**: `payload.ot` agrega `pendiente` / `pendiente_vencida`.
- `_ot_por_campo` sin cambios (las pendientes ya no entran a evaluables).
- ⚠️ El % OT de períodos con guías en curso **diverge deliberadamente del Excel
  del área** (las entregadas siguen cuadrando al 97%).
- **Frontend** (`DashboardCliente`): `SEGMENTOS_OT` pasa a 6 segmentos (ámbar
  `#F59E0B` / naranja `#EA580C`), chips «🕒 Pend.»/«🕒 Venc.» en las tablas,
  Excel con Cumplió = PENDIENTE / PENDIENTE (VENCIDA) sin «Días vs Promesa», y
  chip «🕒 Pendiente (vencida)» en la Trazabilidad.
- **Tests**: `tests/test_ot_pendientes.py` (5). Dep backend + frontend JUNTOS.

## Actualizaciones Recientes (2026-11-09)

### Nuevo módulo: Citas de Entrega (`rutas/citas_entrega.py`)

Registro MANUAL de la cita de entrega de una guía — **fecha + franja horaria**
(hora inicio/fin en la que el cliente puede recibir) — desde `/CitasEntrega`
(menú hamburguesa, `Paginas/CitasEntregaP`). La fecha registrada **GANA sobre
`citas_agendadas`** en el veredicto OT de `_calcular_ot_filas`
(`indicadores_cliente.py`): nueva función `_mapa_citas_entrega` con
precedencia manual → agendada; borrada la manual, el OT vuelve a la agendada.
La franja horaria NO participa del cálculo (el OT compara dates). La fila del
OT lleva los campos aditivos `cita_entrega` (fecha manual) y
`fecha_cita_usada` (la cita con la que SE juzgó); `origen_promesa` sigue
siendo «CITA» (el frontend compara ese literal).

- **Re-agendas**: una guía puede tener VARIAS fechas de cita — subir la misma
  guía con una fecha nueva (mismo archivo o carga posterior) deja la NUEVA
  vigente y la anterior en `historial[]` con quién la asignó; **siempre la
  última es la que usa el OT**. Filas idénticas al estado actual → `sin_cambio`
  (no escriben). El módulo muestra badge «🔁 N» y la tabla de cambios en el
  modal (más reciente primero); `/consulta-guia` (Trazabilidad del portal)
  devuelve `payload.cita_entrega` {fecha, franja, nombre de quién la asignó,
  anteriores[] (más reciente primero)} y `payload.ot.fecha_cita_usada`/
  `cita_manual`.

**Colecciones** (base `integra`, una-colección-un-propósito): `citas_entrega`
(UNA por guía, índice unique; `{guia, fecha 'YYYY-MM-DD', hora_inicio,
hora_fin 'HH:MM', creado_por, actualizado_por, historial[] cap 20}`),
`citas_eliminadas` (las BORRADAS con el doc completo + `eliminada_por`/
`eliminada_el` — auditoría de quién borró qué; patrón anulados_otros_costos)
y `auditoria_citas_entrega` (append-only, el borrado guarda el doc completo).

**Endpoints** (prefix `/citas-entrega`, perfiles ADMIN/COORDINADOR/CONTROL/
OPERATIVO vía `_resolver_usuario` de otros_costos): `GET /` (paginado + q),
`POST /guardar` (upsert por guía; cada entrada de `historial[]` es el CAMBIO
completo {previo, nuevo, por, fecha_cambio}), `DELETE /eliminar` (mueve el doc
completo a `citas_eliminadas`), `GET /eliminadas` (auditoría, ADMIN/CONTROL),
`POST /importar-excel`
(**todo-o-nada**: fecha **dd/mm/aaaa** plana (o ISO o celda datetime), horas
HH:MM con 'H:MM' normalizado, franja inicio ≤ fin; UNA fila inválida → 422
con `errores[]` y NO se guarda nada; escritura bulk_write lotes 1000 en
`asyncio.to_thread`), `GET /exportar`, `GET /plantilla` (público; columna
«FECHA (DD/MM/AAAA)» con celda de fecha real DD/MM/YYYY — sin fila de nota,
que rompería el todo-o-nada al subir la plantilla sin limpiar),
`GET /auditoria` (ADMIN/CONTROL).

⚠️ Cada escritura limpia **DOS caches** (`_limpiar_caches_ot`):
`_CACHE_GUIAS` (TTL 300 s) y la entrada `citas_entrega` de `_CACHE_TABLAS`
(TTL 600 s) — sin la segunda, el cambio del OT tarda hasta 10 min en verse.

⚠️ **Trampa Mongo ($each en $set)**: el append al `historial` NO puede ir como
`{'$each': [...]}` dentro de `$set` — Mongo guarda el dict literal y el campo
deja de ser lista (el frontend no muestra nada, sin error). Bug detectado y
corregido el mismo día en `citas_entrega.py` **y en `novedades_ot.py`** (que
lo tenía latente): el historial se reescribe COMPLETO por `$set` con la lista
saneada por `_historial_lista` (recupera las entradas de los dicts corruptos
→ cada guardado AUTO-REPARA el doc; además `reparar_historial_citas.py`
arregla todos los docs de una vez, idempotente).

Tests: `tests/test_citas_entrega_ot.py` (15: precedencia, fallback,
None-safe, re-agendas, auto-reparación, eliminadas+permisos, plantilla
dd/mm/aaaa, Excel todo-o-nada). Dep backend + frontend JUNTOS.

## Actualizaciones Recientes (2026-11-09, 2.ª tanda)

### Ubicación del vehículo (API Monitor/Mayasoft) en la Trazabilidad del portal

`GET /indicadores-cliente/{id}/consulta-guia` ahora adjunta **`payload["vehiculo"]`** — la última posición GPS del vehículo de la placa de la guía según la **API Monitor de Mayasoft** (contrato `api monitor.pdf`, DD-EST-02) — **SOLO cuando la guía NO está entregada** (mismo criterio del frontend: `Estado` con `ENTREGA` o `DIGITALIZADA`, helper `_guia_ya_entregada`). El panel «🚛 Ubicación del vehículo» del portal (Trazabilidad) pinta ubicación textual, velocidad/estado GPS, reporte GPS, ETA y **mapa embebido** de Google Maps.

- **`Funciones/monitor_ws.py` (nuevo)**: cliente httpx async, contrato **no lanza** (`consultar_vehiculo_monitor(placa, transport=None)` → `{ok, existe, vehiculo{...}}`). Login POST form-urlencoded con **token cacheado** (`asyncio.Lock` + `time.monotonic`, TTL configurable); re-login + 1 reintento ante 401/403. De la lista de manifiestos por placa elige el **vigente** (`delivered != "Finalizado"`, más reciente; si todos finalizados, el último). Devuelve saneado (`placa, manifiesto, estado_viaje, conductor, ubicacion, lat, lng, fecha_reporte_gps, velocidad, estado_gps, eta_fecha, eta_distancia_km`) — nunca el historial `location[]` completo. `trust_env=False`, sin proxy. `transport=` inyectable para tests (patrón `RNDCClient`).
- **Degración total**: sin `MONITOR_*` en env → `{ok: False, sin_credenciales}` (solo log); cualquier fallo de Monitor queda en `logger.warning` y **NO rompe la consulta de la guía** (que ya tardó 40-90s en el SOAP).
- **Env vars**: `MONITOR_BASE_URL` (default `https://integra.mayasoft.ai` — ⚠️ el PDF muestra `monitorpiloto`/`monitorqa` en los ejemplos pero el ambiente real de Integra es `integra`; probado 2026-11-09 con usuario `INTEGRA`), `MONITOR_USER`, `MONITOR_PASSWORD`, `MONITOR_TIMEOUT_S` (20), `MONITOR_TOKEN_TTL_S` (1500), `MONITOR_AUTH_SCHEME` (vacío = token tal cual en el header — así funciona en `integra.mayasoft.ai`). Sonda de prueba: `python scripts/probar_monitor.py <placa|guía>` (resuelve guía→placa en el TMS como el portal).
- Tests: `tests/test_monitor_ws.py` (12: cache de token, re-login 401, selección de manifiesto, saneado, sin credenciales, endpoint — guía entregada no consulta, fallo no rompe). Suite: 955 OK. Dep backend + frontend JUNTOS.

## Actualizaciones Recientes (2026-10-31)

### Indicadores — Rework TOTAL del On Time replicando el Excel operativo real

El % OT deja de ser aproximado: `rutas/indicadores_cliente.py` ahora **replica `calculo real ot.xlsx`** (hoja BASE, 30.201 filas, fórmulas BB..BP). Documentación completa en `INDICADORES.md` §3. Lo esencial del backend:

- **5 tablas del Excel del área cargadas a Mongo `integra`** con `importar_tablas_ot_real.py`: `tiempos_entrega` (188, CARGA), `tiempos_entrega_st` (237, ST: envío directo por DESTINO / recolección por ORIGEN), `correcciones_nombres` (254, clave alfanumérica), `novedades_siscore` (856, guía→MOTIVO del reporte de novedades) y `citas_agendadas` (7.790, CITASACT, VLOOKUP primera aparición). ⚠️ **(2026-11-12) MONGO ES LA FUENTE DE VERDAD**: el Excel `calculo real ot.xlsx` fue ELIMINADO del repo y el script quedó **deprecated — NO ejecutar** (hacía delete+insert y borraría toda edición manual; respaldo histórico del Excel solo en git). Los cambios de tiempos/correcciones van directo en las colecciones (ej. PUERTO CONCORDIA/META/3 agregado a `tiempos_entrega`, caso 801233225).
- **Motor `_calcular_ot_filas`** (misma función para gráfico Y tabla): tipo_servicio (FK ST / …REC / …DEV / 722… / CARGA) → tipo_st (ST+origen BOGOTA+CST→RECOLECCION, ST+BOGOTA→ENVIO DIRECTO, ST+otro origen→RECOLECCION) → municipio/dpto real con `correcciones_nombres` → ruta URBANO/NACIONAL → días de las tablas (fallback 12/8 DEV/MUESTRA — **2026-12-07: también en HÁBILES**, antes calendario como el Excel) → promesa con `_sumar_dias_habiles` (≡WORKDAY; CARGA con novedad EN ACONDICIONAMIENTO cuenta desde `fecha_carga`) → **veredicto contra la entrega ó HOY** (las EN CURSO se juzgan: sin vencer = cumple).
- **Cita: SOLO `citas_agendadas`** (ni `fecha_cita` del TMS ni `citas_kabi` — traen re-agendadas y divergían ~1.700 veredictos). **Novedad: SOLO `novedades_siscore`** — ⚠️ la columna `novedad` del informe es el último evento ('ENTREGA DIGITALIZADA' en 57k filas) y NO sirve como proxy. `tarifas.promesa_entrega_dias` YA NO se usa.
- **Novedades justificadas (/NovedadesOT) siguen vigentes**: `_adjuntar_novedades` marca las guías justificadas de `novedades_justificadas_ot` y el segmento «Justificadas» se fusionó con **«Con novedad»** — ambas auto-cumplen: % OT = (cumplieron + conNovedad) / (cumplieron + noCumplieron + conNovedad).
- **Conciliación** (`conciliar_ot_real.py`): **97,0% match en entregadas** (28.739/29.620) contra el Excel; el 3% restante bloqueado por las columnas del Bot 001 (ciudad/dpto origen, dpto destino, fecha_carga — el lookup `_dias_tabla` degrada a municipio único/prefijo único mientras tanto).
- **Bot 001 (repo `agentes`, copia local en `AGENTE IA/Bot 001`)**: extendido con `ciudad_origen`/`departamento_origen`/`departamento_destino`/`fecha_carga` (DATE; en `COLUMNAS_FECHA` y `CAMPOS_ACTUALIZAR` para backfill vía ON CONFLICT). PENDIENTE: push al repo + backfill por trozos de ~15 días.
- `GET /indicadores-cliente/{id}/consulta-guia` corre la MISMA `_calcular_ot_filas` sobre la guía consultada → veredicto OT individual (✔/✘/✔ Justificada/Sin evaluar).
- Deploy backend + frontend JUNTOS.

## Actualizaciones Recientes (2026-11-13)

### Trazabilidad por guía en el bot de WhatsApp (helper compartido)

La consulta de guía del flujo 🧾 CLIENTE del bot (`rutas/whatsapp_integra.py`,
`_procesar_siscore_y_responder`) pasa de formatear SOLO el SOAP crudo de
Siscore a mostrar la MISMA Trazabilidad enriquecida de la pestaña 🧭 del
portal. Para no duplicar lógica, TODO el enriquecimiento del endpoint
`GET /indicadores-cliente/{id}/consulta-guia` (placa/ciudad del TMS, veredicto
OT con `_calcular_ot_filas`, otras guías del vehículo, ubicación Monitor,
novedad justificada, cita de entrega, evidencia digitalizada y persistencia
de anuladas en `guias_anuladas`) se extrajo a **`Funciones/trazabilidad_guia.py`
— `enriquecer_consulta_guia(guia, payload, nombres_cliente, detectada_por)`**.

- **Endpoint**: queda igual en respuesta (el portal no cambia); delega en el
  helper con `nombres_cliente=pg_nombres` (el portal externo no descubre
  guías de otros clientes) y `detectada_por=usuario`.
- **Bot**: muestra **CUALQUIER guía** (decisión del 2026-11-13: sin filtro de
  cliente → `nombres_cliente=None` lista las compañeras de viaje de todos los
  clientes). `detectada_por="wa:<número>"` queda en la auditoría de
  anuladas — como comparte proceso con el endpoint, una anulación detectada
  por el bot también limpia los caches del OT del portal. Timeout del SOAP
  60s→**90s + 1 intento** (mismo fix 2026-11-06 del portal: el WS responde en
  40-90s). Si el enriquecimiento falla, degrada al formato viejo de solo WS.
- **Mensaje WA** (`formatear_trazabilidad_guia` en `Funciones/siscore_ws_format.py`;
  **rediseño UX 2026-11-13 misma tarde**): estructura por secciones priorizando
  lo que el cliente necesita — 📦 *Seguimiento de envío* + estado amigable con
  descripción (🚚 En distribución / ✅ Entregado / 🚛 En tránsito / 🕒 Pendiente /
  ⊘ Anulada / ⚠️ Con novedad / 📦 En acondicionamiento — match por subcadena
  normalizada sin tildes) → 📍 Origen y destino (y Recibió si hay) → 🕒
  *Ubicación y llegada estimada* (ubicación ACORTADA a 3 componentes de la
  dirección geocodificada de Monitor + velocidad, ETA, km restantes, reporte
  GPS y link a Google Maps; **ETA ya pasada** (vs `_ahora_colombia()`, naive)
  → «pendiente de actualización», nunca una llegada futura que ya ocurrió;
  0 km/h se muestra tal cual = detenido) → ✅ *Cumplimiento de entrega*
  (lenguaje de cliente: Entregado a tiempo / Entregado fuera de tiempo
  (+«(justificada)») / Dentro del plazo / Plazo de entrega vencido / Con
  novedad — cuenta como cumplida / Cumplimiento por confirmar; «Fecha
  compromiso» = cita usada si se juzgó por CITA, si no la promesa; NUNCA
  presenta como entrega confirmada un envío que solo está en plazo) + 📅
  cita de entrega con franja → 📋 *Detalles del envío* (cliente, servicio,
  piezas, vehículo, conductor, fechas) → 📜 *Historial de movimientos*
  (últimos 6 con icono por tipo, «…y N más»). **El enlace «Seguimiento en
  línea» SOLO se muestra con la guía ENTREGADA** (regla del usuario: se
  valida el estado ACTUAL real — `_guia_entregada_estado`, normaliza
  tildes/mayúsculas/espacios, ENTREGA/DIGITALIZADA — no el historial; la
  evidencia digitalizada sigue reemplazándolo como en el portal; el GPS es
  independiente). Reglas de visibilidad del bloque GPS intactas: nada si
  Monitor falló, manifiesto Finalizado, `coincide_guia=false` (bot de cara a
  clientes) o sin NINGUNA posición (caso 801233636/NNM001). Acotes 4096
  chars: 6 movimientos, 6 compañeras, justificación 120, ubicación 80.
- **Evidencia digitalizada**: la URL pública del PNG de Siscore (día de
  EMISIÓN) la computa ahora el BACKEND (`url_evidencia_guia`, espejo del
  armado que hacía el frontend) y viaja como `payload.evidencia_url`.
- `_guia_ya_entregada` quedó como alias en el router (la lógica vive en el
  helper); el helper resuelve colecciones/caches/OT PEREZOSAMENTE vía
  `rutas.indicadores_cliente` (sin import circular y los patches de los tests
  sobre ese módulo siguen funcionando).
- Tests: `tests/test_trazabilidad_guia.py` (24). Dep **SOLO backend**. Para
  la ubicación del vehículo en el bot hacen falta las `MONITOR_*` en Render
  (pendientes desde el 2026-11-09) — sin ellas el bloque 🚛 simplemente no
  aparece.

## Actualizaciones Recientes (2026-11-20)

### Telemetría del portal — filtros de audiencia y foco de usuario (`rutas/telemetria.py`)

`GET /telemetria/resumen` suma 2 params opcionales (retrocompatibles): **`audiencia`** (`todos` default | `clientes` = perfil CLIENTE | `internos` = resto, incl. perfil null) y **`usuario_filtro`** (acota TODO el resumen — KPIs, por_día, pestañas — a un usuario; se matchea `.strip().upper()`). Echo en `rango`. Para las reuniones con el cliente: elegir «Clientes» (o enfocar a una persona) y mostrar SU uso del portal. Verificado: clientes 26 + internos 103 = 129 eventos. Dep **backend + frontend JUNTOS** (si se separan, backend antes: FastAPI ignora params desconocidos y el filtro no aplicaría).

### `correcciones_nombres` depurada 254 → 26 docs (DATOS, sin deploy)

- **Fix guías 801232548/49** («No aplica» estando entregadas): `ciudad_destino='Â CIENAGA'` (mojibake NBSP del CSV del TMS) → `_norm_nombre` lo reduce a `'A CIENAGA'` y ningún nivel del lookup matcheaba `CIENAGA/MAGDALENA` (3 días) de `tiempos_entrega`. Solución: doc `{error:'A CIENAGA', correccion:'CIENAGA'}`. Tras el fix quedan **«No cumplieron»** (promesa 06-nov, entrega 09-nov).
- **Depuración**: borradas las 230 identidades (`error == correccion`) inútiles, PERO **11 claves identidad se quedan** porque la clave de lookup ALFANUMÉRICA las hace canonicalizar basura real del TMS (`'BOYA CA'`→BOYACA, `'CUNDINAMARC A'`, `'SANTAMARTA'`, `'VALLEDEL CAUCA'`, `'SANTA FE DE ANTIOQUIA'` + BOGOTA/POPAYAN/APARTADO/ANTIOQUIA/RIONEGRO/TULUA por colisiones) — sin ellas esas 11 guías caen a «No aplica». También se eliminaron duplicados y quedó 1 doc por clave (las colisiones BOGOTA/APARTADO resolvían por ORDEN de `find()`, no determinista). **Método seguro para tocar la colección**: replicar norm/alnum, computar claves usadas por los DISTINCT reales de PG y verificar equivalencia del mapa = 0 diffs ANTES de borrar. Respaldo: `integrappi/correcciones_nombres_respaldo_2026-11-20.json`.
- **Bot 001** (repo `agentes`): `ciudad_destino` entró a `CAMPOS_ACTUALIZAR` — antes solo se escribía al INSERT y una corrección de destino hecha en Siscore quedaba ignorada. ⚠️ PENDIENTE push al repo (copia local en `AGENTE IA/Bot 001/`).

## Actualizaciones Recientes (2026-11-20, 2.ª tanda)

### Fix WhatsApp de verificación — parámetro nombre vacío (#131008) (`rutas/conductores.py`)

El WhatsApp de verificación de cuenta (`enruta_continuar_registro`, ya creada y
aprobada en Meta) fallaba con `400 (#131008) "Parameter of type text is missing
text value"` desde el mismo día del feature: **el registro público ya no pide
`nombre`** (desde 2026-10-06 lo aporta la IA en el paso 2), así que `{{1}}`
viajaba como `""` y Meta rechaza parámetros de texto vacíos. Fix en
`_enviar_wa_generico`: `[nombre or "usuario", enlace]` (mismo patrón que
`_enviar_wa_autorizacion`). Repara de paso `recordatorio_cuenta` y el reenvío
(`/reenviar-verificacion`), que usan el mismo helper. Tests OK. Dep **SOLO backend**.

### Fix «Cuentas sin vehículo» — cuentas nuevas INVISIBLES en VistaAlta (`limit(500)` sin orden)

`GET /conductores/sin-vehiculo` hacía `find({"activo": {"$ne": False}}).limit(500)`
**sin orden**: la colección pasó de ~200 a **1.100+ activos** y el orden natural
dejaba las cuentas NUEVAS después del corte — exactamente las que Seguridad
necesita ver para reenviar verificación/recordatorio (caso real
caronte779@gmail.com: cuenta existente, activa, sin verificar, invisible en
`/revision/alta`). Fix: tope de seguridad `limit(5000)` + **proyección de 6
campos** (antes el `find` traía el doc COMPLETO, incluido el hash de la clave,
para usar 6 campos). Verificado contra prod: 1.100 traídas, la cuenta incluida.
Tests OK. Dep **SOLO backend** (mismo deploy del fix anterior).

## Actualizaciones Recientes (2026-11-12)

### HOY en hora de Colombia en toda la lógica OT (fix 801233440)

El servidor de Render corre en **UTC**: después de las 7 pm colombianas (UTC−5)
`date.today()` ya devolvía el día SIGUIENTE. Efecto (caso 801233440, cita 11-nov,
consultada la noche del 12-nov): `/pendientes` reportaba `dias_vs_limite: 2` (13−11
en UTC) en vez de 1, y `_calcular_ot_filas` podía marcar guías «Pendientes vencidas»
un día antes. Fix: helper **`_hoy_colombia()`** (`datetime.now(timezone(timedelta(hours=-5))).date()` — Colombia no tiene horario de verano, sin dependencias) reemplaza los 2 `date.today()` (`_calcular_ot_filas` y `/pendientes`). Dep **SOLO backend**. Tablas del OT: **Mongo es la fuente de verdad** — Excel eliminado, `importar_tablas_ot_real.py` bloqueado (ver nota 2026-11-12 en la sección de las 5 tablas).

## Actualizaciones Recientes (2026-11-10)

### ANALISTA entra al portal «Mis Indicadores»

El perfil **ANALISTA** ahora ve los indicadores del portal de clientes externos (`/indicadores/mis-clientes`), con el mismo tratamiento que VISUALIZADOR (2026-11-05): `/mis-indicadores` le devuelve **TODOS los dashboards publicados**, sin depender de la asignación `clientes_siscore` (`indicadores_cliente.py`: `perfil in ("ADMIN", "VISUALIZADOR", "ANALISTA")`). `_verificar_acceso_cliente` no lo restringe (solo aplica a perfil CLIENTE), así que `/guias?usuario=` le responde igual que a un interno. Cambio espejo en el frontend (tarjeta del menú `/indicadores` + gate de `PanelMisClientes` — ver `integrapp-next/README.md` 2026-11-10). Dep backend + frontend JUNTOS.

### Endpoint `/pendientes` — guías en curso con días vs la cita/promesa

`GET /indicadores-cliente/{cliente_id}/pendientes?grupo=&usuario=` (2026-11-10): TODAS las guías EN CURSO del cliente (segmentos «Pendientes»/«Pendientes vencidas» del OT, sin filtro de período) para las tablas de la pestaña Operación del portal. Misma pasada que `/guias` (`guias_minimas_cliente` + `_calcular_ot_filas`); las en curso con novedad quedan fuera (su segmento es «Con novedad»). Cada fila lleva el **límite** con el que se juzga (`fecha_cita_usada` — manual de /CitasEntrega o agendada — y si no, `fecha_promesa`) y **`dias_vs_limite`** = días calendario HOY − límite. Orden: vencidas de la más atrasada a la menos, en curso de la que vence primero a la que vence después. Cache `_CACHE_PENDIENTES` (TTL 300 s) que **también limpian** las escrituras de citas (`citas_entrega.py`, `/citas` plan B) y novedades (`novedades_ot.py`) — una cita nueva mueve una guía de segmento. Helper `_fila_pendiente` + tests en `tests/test_ot_pendientes.py`.

### FIX: `fecha_promesa` es la CITA cuando el veredicto se juega por cita (801232391)

En `_calcular_ot_filas`, el branch `elif cita:` ponía `origen_promesa='CITA'` pero dejaba en `fecha_promesa` la **promesa de TARIFA** → el detalle/informe mostraba «F. Promesa 06/11 cita» mientras la Trazabilidad (que usa `fecha_cita_usada`) mostraba la cita real 09/11. Fix: `f_promesa = cita` en ese branch — la «F. Promesa» de la fila es ahora **la fecha con la que SE JUZGÓ**, así informe, modal del día, Excel («Días vs Promesa» = entrega − cita) y Trazabilidad muestran la misma fecha. Los días del destino siguen en `dias_promesa`. Test de regresión: `test_fecha_promesa_es_la_cita_cuando_gana_la_cita` (`tests/test_citas_entrega_ot.py`). Dep solo backend.

### ANULADAS auto-cumplen como «Con novedad» (caso 801232571)

Las guías con estado **ANULADA** del TMS entraron a `_ESTADOS_TMS` y en `_calcular_ot_filas` **auto-cumplen** (`ot=1` + `cumple_novedad`, rama `anulada` primera en el veredicto): el servicio se canceló, no es un incumplimiento del transporte. Antes: `estado=null` (contaban en «sin info» del resumen) y, al no tener entrega, caían al segmento **Pendientes vencidas**. Ahora van a **«Con novedad»** (cuentan como cumplidas en el % OT, igual que una justificada), NO son pendientes (tampoco en `/pendientes`), salen de `en_proceso` del resumen y `/consulta-guia` viaja `ot.anulada` — la Trazabilidad pinta chip morado «⊘ Anulada» propio y el panel 🚛 de Monitor NO consulta anuladas. Espejo frontend: chip «⊘ Anul.» en el OT del informe y del detalle del día, «SÍ (anulada)» en el Cumplió de los Excel (`tests/test_ot_pendientes.py::test_anulada_auto_cumple_como_novedad`).

**⚠️ Segunda parte (mismo día): el informe del TMS NUNCA trae 'ANULADA'** — verificado contra la tabla (estados reales: ENTREGADO/CON NOVEDAD/PENDIENTE/En distribucion/Transito Nacional/vacío); la 801232571 quedó «Transito Nacional» y por eso seguía en Pendientes vencidas aunque la Trazabilidad dijera ANULADA (esa viene del WS de Siscore en vivo, otra fuente). Fix: colección **`guias_anuladas`** + mapa `_mapa_guias_anuladas` (TTL 600 s) — `/consulta-guia` **persiste** cada guía que el WS reporta anulada (primera vez, con quién/detección; limpia `_CACHE_GUIAS`, `_CACHE_PENDIENTES` y la entrada del mapa) y `_calcular_ot_filas` la trata como anulada (fila con `anulada: true`, `ot.anulada` en la consulta). Detección orgánica: una anulada entra al sistema la primera vez que alguien la consulta en la Trazabilidad (sembrada a mano la 801232571). Test: `test_anulada_detectada_por_ws_though_informe_dice_transito`.

## Actualizaciones Recientes (2026-11-19)

### Otros Costos — Devolución dirigida + retorno directo (no repetir toda la cadena)

**Problema**: si una solicitud ya avanzada (ej: en bandeja de Financiero) tenía un error de UNA persona (el Analista que registró mal en Vulcano, o el operativo que digitó mal), `/devolver` la tiraba SIEMPRE hasta el creador y al corregir recorría de nuevo TODA la cadena (aprobación → trámite → pago).

**Solución** (2 mecanismos en `rutas/otros_costos.py`):

1. **Devolución dirigida** — `POST /otros-costos/devolver` suma `devolver_a` (`Literal["operativo","tramite"]`, default `"operativo"` = comportamiento de siempre):
   - `devolver_a="tramite"` (sólo desde la bandeja de Financiero: aprobada + `tramite_vulcano=="ok"`; en otro estado → 422): la solicitud **se queda en `aprobado`** y el trámite vuelve a `pendiente` → cae en la bandeja del ANALISTA para que corrija su registro en Vulcano. Al marcar trámite OK de nuevo vuelve naturalmente a Financiero (retorno directo implícito). Se notifica al ANALISTA con la misma plantilla `oc_para_tramite` (sin plantillas nuevas en Meta).
   - En ambos destinos se persiste **`devolucion_info`** (el "punto de retorno"): `{etapa, estado_retorno, tramite_retorno, devuelto_por{usuario,nombre,rol}, fecha, motivo}`. El movimiento de historial lleva `devuelto_a` para la trazabilidad.
2. **Retorno directo** — `POST /otros-costos/enviar-aprobacion` suma `retorno_directo: bool` (default `False` = cadena completa como siempre). Con `True` y habiendo `devolucion_info`: la solicitud vuelve **directo al estado/trámite en que estaba cuando la devolvieron** (ej: `aprobado` + trámite `ok` = bandeja de Financiero; `aprobado` + `pendiente` = Analista), se limpia `devolucion_info` (`$unset`) y se notifica al actor de destino (`oc_para_pago` / `oc_para_tramite`). Sin `devolucion_info` y `True` → 422. **Quien corrige decide**: directo (sólo era ese dato) o cadena completa (la corrección cambia algo que las demás etapas deben revisar).
   - `/marcar-tramite-vulcano` en `ok` sobre una devolución `etapa=="tramite"` consume la marca (`$unset` de `devolucion_info`) — el ciclo se completó.

Todo retrocompatible: peticiones sin los campos nuevos se comportan exactamente como antes. Tests: `tests/test_devolucion_dirigida_oc.py` (7). Dep **backend + frontend JUNTOS**.

## Actualizaciones Recientes (2026-11-19, 2.ª tanda)

### Uso del vehículo < 50% → autorización de CONTROL obligatoria (Pedidos y SolicitudVehiculos)

**Regla**: si el % de uso del vehículo solicitado (`kg reales ÷ tope del tipo`, la misma columna «% Uso»; tipo SICETAC con respaldo del sugerido) es **menor al 50%**, el vehículo pasa a autorización de **CONTROL** aunque el flete cumpla (PREAUTORIZADO/PREAPROBADO o solo COORDINADOR). **Gana el estado más restrictivo** (mismo criterio del sobrecosto >7% y del municipio restringido). Sin tipo evaluable (sin tope conocido) la regla NO aplica. Es una regla permanente (`UMBRAL_USO_CONTROL = 0.5`), NO está tras variable de entorno.

**Pedidos** (`rutas/pedidos.py`): helper `aplicar_regla_uso(estado, kg, tipo_sicetac, tipo_sugerido)` + `requiere_control_por_uso`, aplicado en los **4 puntos** donde se calcula el estado: carga masiva (`cargar-pedidos`), `ajustar-totales-vehiculo` (editar vehículo; los kg reales se izan antes del cálculo y reutilizan en el `$set` del total físico), `fusionar-vehiculos` y el `_calc` de `dividir-vehiculo`. Como el frontend de Pedidos solo pinta el estado del backend (y `perfilPuedeAutorizar` ya distingue CONTROL), ahí no hubo cambio de frontend.

**SolicitudVehiculos** (`rutas/siscore_consultas.py`): helpers `_uso_vehiculo_planilla` / `_requiere_autorizacion_control_uso` / `_aplicar_regla_uso_control`, aplicados en los mismos 4 puntos que el bloqueo por municipio (patrón idéntico): `guardar-busqueda` (planilla nueva y **re-consulta** — si el estado preservado quedó por debajo de CONTROL y el uso aplica, sube), `actualizar-planilla-pedidos` (edición; evalúa sobre el doc mezclado con el `tipo_veh_sicetac` editado) y `actualizar-estado-planilla` (Enviar — mutación ANTES del historial/notificaciones). Log de auditoría `[USO<50%]`. Los estados CREADO/APROBADO pasan sin cambio; las ya en REQUIERE_APROBACION_CONTROL o aprobadas no se tocan.

⚠️ Aplica «de ahora en adelante»: los vehículos/planillas YA creados en PREAUTORIZADO/PREAPROBADO no se migran; suben de tier la próxima vez que se recalculan (edición, re-consulta o al Enviar). Tests: `tests/test_regla_uso_control.py` (10). Dep **backend + frontend JUNTOS** (SV necesita el espejo del frontend; Pedidos sólo backend).

## Actualizaciones Recientes (2026-11-17)

### Autorización de datos (habeas) y verificación de cuenta TAMBIÉN por WhatsApp

Motivación de soporte: los implicados «crean un correo y el link no llega» y quedan
atascados. El WhatsApp entra como **segundo canal** en TODOS los envíos de enlaces
de `rutas/conductores.py`. Fire-and-forget (patrón `_enviar_wa_*`): si Meta falla o
la plantilla no está aprobada, solo queda el log — el correo NUNCA se cae.

**Plantillas a crear/aprobar en Meta Business Manager** (categoría **Utilidad**,
idioma **es_CO** EXACTO, sin botones; el ejemplo de la variable de enlace debe ser
URL completa con `https://` o la revisión la rechaza):

| Plantilla | Variables | Para |
|---|---|---|
| `autorizacion_datos` | `{{1}}` nombre · `{{2}}` placa · `{{3}}` enlace habeas | Link /AutorizacionDatos |
| `enruta_continuar_registro` | `{{1}}` nombre · `{{2}}` enlace /VerificarCorreo | Activación de cuenta. ⚠️ El nombre/cuerpo EVITA lenguaje de verificación a propósito: Meta reclasifica «confirma tu correo»/«activa tu cuenta» a Autenticación, cuyo cuerpo FIJO solo admite un código de un solo uso — NO un enlace con URL |
| `recordatorio_cuenta` | `{{1}}` nombre · `{{2}}` enlace del login | Recordatorio sin placa |

**Habeas (`_solicitar_autorizacion` + endpoint nuevos)**:
- `SolicitarAutorizacionInput` suma `celular` opcional; el token en `tokens_autorizacion`
  guarda `celular` + `wa_enviado` (True solo con 200 real de Meta, vía
  `_enviar_wa_autorizacion`). La aceptación registra canal **`vinculo_whatsapp`**
  (antes siempre `vinculo_correo`) + `sujeto_celular` — evidencia fiel del canal.
  `/habeas-data` expone `token_pendiente_celular`.
- `enviar_autorizaciones_pendientes` (auto al pasar a revisión) resuelve el celular
  por cédula desde la ficha (`condCelular`/`propCelular`/`tenedCelular`; el dueño de
  remolque NO tiene campo de celular en la ficha → solo manual). Helper compartido
  `_correos_y_celulares_ficha`.
- **`POST /conductores/autorizacion/reenviar-pendientes`** `{placa}` (botón por fila
  de «Estudios por antigüedad»): reenvía correo+WA con `forzar` (link anterior
  anulado) a TODAS las personas sin aceptación de la ficha; ya-autorizados fuera;
  devuelve detalle por cédula para el Swal.

**Verificación de cuenta (el atasco real: registro → correo no llega → no puede continuar)**:
- `/conductores/registrar`: nuevo `celular` opcional en el registro público → además
  del correo, WA con el enlace de verificación (background).
- `POST /{id}/reenviar-verificacion` y `/{id}/recordatorio-vehiculo` (Seguridad):
  body opcional `{correo, celular}` — helper `_aplicar_correo_celular` **corrige un
  correo mal digitado** (caso GMAIL.XOM: sin el fix, el WA rescata la activación pero
  la cuenta queda «✓ Verificado» con un correo MUERTO), valida dominio (400) y
  colisión con otra cuenta (409), persiste ambos y manda el WA **inline**
  (`asyncio.to_thread` → la respuesta reporta `whatsapp: true/false` real).
- `/reenviar-verificacion` público (anti-enumeración): si la cuenta ya tiene celular
  guardado, también WA en background; respuesta sigue siendo neutra.

**⚠️ NO confundir los enlaces**: `/VerificarCorreo` (48 h) = activar la CUENTA;
`/AutorizacionDatos` (30 días) = habeas. Con cuenta, la persona acepta las
declaraciones EN el portal al primer ingreso; el link habeas es para sujetos SIN
cuenta (o rescatados por Seguridad).

Tests: `test_autorizacion_sujetos.py` (10), `test_cuentas_sin_vehiculo.py` (incluye
`test_corrige_correo_xom_y_manda_whatsapp`). Trampa entorno local: un paquete
`tests` en site-packages tapaba el directorio local — fix `tests/__init__.py` vacío.
Dep **backend + frontend JUNTOS**.

## Actualizaciones Recientes (2026-11-19)

### Nuevo módulo: Telemetría de uso del portal de clientes (`rutas/telemetria.py`)

Mide la adopción del portal de indicadores de clientes (`/integrapp/indicadores/mis-clientes/fresenius-kabi/` y los demás wrappers de `DashboardCliente`): quiénes lo usan (cualquier perfil), con qué frecuencia diaria, qué pestañas y qué acciones — para reportar números al cliente.

**Colección `eventos_portal`** (bd `integra`, una colección = un propósito): `{fecha (datetime UTC), fecha_col ("YYYY-MM-DD" hora Colombia), usuario, nombre, perfil, regional, cliente_id, modo (externo|interno), evento, detalle, sesion_id, user_agent, ip}`. Índices `(cliente_id, fecha_col)`, `(usuario, fecha_col)`, `evento`, `fecha_col` y **TTL de 180 días sobre `fecha`** — ⚠️ el TTL va sobre datetime BSON; Mongo NO aplica TTL sobre strings como `fecha_col`. Ajustable con `collMod` si algún día se quiere comparativa anual.

**Endpoints**:
- `POST /telemetria/evento` — beacon del frontend (fire-and-forget, `keepalive`). **NUNCA falla**: evento/modo fuera de los válidos → `200 {guardado: false}`; usuario se resuelve **best-effort** con `_resolver_usuario` (otros_costos) — desconocido se guarda crudo con `perfil: null`, sin 401 (inverso del patrón de autorización normal). `detalle` saneado (claves/valores str recortados, máx 8). Eventos: `pageview`, `pestana`, `consulta_guia`, `pendientes`, `export_excel`.
- `GET /telemetria/resumen` — **solo ADMIN** (`_resolver_usuario` + `_requiere`). Query: `usuario` (obligatorio), `cliente_id` (opcional), `desde`/`hasta` `YYYY-MM-DD` (default últimos 30 días; 422 si formato inválido o desde > hasta). Devuelve `{kpi {eventos_total, usuarios_unicos, sesiones_unicas, dias_activos}, por_dia, por_usuario (con dias_activos, ultima_conexion y desglose por_evento), por_evento, por_pestana, por_cliente}` — KPIs derivados en Python de las agregaciones (`$group/$addToSet/$sum`, agrupación por `fecha_col`).

Registrado en `main.py` como `ruta_telemetria`. Tests: `tests/test_telemetria_portal.py` (8, corren con `python _stub_bd.py tests.test_telemetria_portal`). Los datos empiezan a acumularse SOLO tras el deploy. Dep **backend + frontend JUNTOS** (los beacons necesitan el endpoint).

## Actualizaciones Recientes (2026-11-23)

### Auditoría de tarifarios: perfil CONTROL + historial de cambios (`rutas/historial_tarifas.py`)

El perfil **CONTROL** ahora puede gestionar los dos tarifarios (antes `/GestionTarifasRutas` era solo ADMIN y `/Tarifas` cualquier logueado), y **todo cambio queda auditado** para responder ante auditoría (quién creó/modificó/eliminó tarifas y cuándo).

**Colección nueva `historial_tarifas`** (un evento = un doc; sobrevive a eliminaciones): `{accion (creacion|edicion|eliminacion|carga_masiva), tarifario (fletes|fletes_rutas_fmc), registro ("ORIGEN → DESTINO" / "CC → RUTA"), registro_id, usuario, nombre_usuario, rol, fecha (UTC ISO), campos_modificados [{campo, valor_anterior, valor_nuevo}] (diff antes→después), snapshot (eliminaciones: doc completo), resumen (carga masiva: insertados/errores/borrados + snapshot_borrados en fletes, cuyo masivo REEMPLAZA TODO con delete_many+insert_many — el snapshot permite restaurar), ip}`.

- **Seguridad**: patrón otros_costos — cada endpoint de escritura recibe `usuario` (**obligatorio**: Query en REST, Form en los masivos) y lo resuelve con `_resolver_usuario` (perfil REAL de `baseusuarios`, 401/403) + `_requiere(PERFILES_EDICION_TARIFAS = {ADMIN, CONTROL})`. El backend NO confía en el perfil del frontend.
- **Endpoints instrumentados**: POST/PUT/DELETE y cargar-masivo de `/fletes` y `/fletes-rutas-fmc`. Los GET no cambian (Pedidos lee la colección `tarifas` directo por Mongo, sin efecto). `POST /fletes/cargar-otros-costos` (config_otros_costos) NO se toca.
- **Nuevo router `/historial-tarifas`**: `GET /?usuario=&tarifario=&limite=` → eventos más reciente primero; solo ADMIN/CONTROL.
- **Frontend**: `ModalHistorialTarifas` compartido (tabla con diffs antes→después, snapshot expandible de eliminaciones, filtro por tarifario, export Excel con xlsx) en `/Tarifas` y `/GestionTarifasRutas`; `/Tarifas` en modo **solo lectura** para perfiles ≠ ADMIN/CONTROL (sin botones de editar); API clients envían `usuario` (cookie `usuarioPedidosCookie`).
- Tests: `tests/test_historial_tarifas.py` (21; TestClient sobre app FastAPI envuelta — el handler 422 vive en la app, no en el router pelón). Dep **backend PRIMERO, luego frontend JUNTOS** (si el frontend nuevo llega antes, toda escritura falla con 422 por falta de `usuario`).

**Historial por tarifa (2026-11-23, 2.ª tanda)**: `GET /historial-tarifas/` suma `registro` (filtra una tarifa específica "ORIGEN → DESTINO" / "CC → RUTA"), `accion` e `incluir_masivas` (con `tarifario`; en `fletes` el masivo REEMPLAZA todo, así que toda tarifa vivió esos eventos). Los modales de EDICIÓN de ambos tarifarios muestran «Historial de esta tarifa» (`HistorialPorRegistro`, exportado de `ModalHistorialTarifas`) — en GTR se ancla a los valores ORIGINALES (`modalEditar`), no al form en edición. El botón «Historial» general se CONSERVA: es el único lugar donde se ven eliminaciones y cargas masivas de tarifas ya borradas + export Excel de auditoría. Menús de usuario de Pedidos y PedidosCompletados: ítem «Tarifas» ahora ADMIN+CONTROL (antes solo ADMIN). 26 tests.

### Biometría: montado el puente de la app de escritorio HuellasIntegrapp (`rutas/puente_biometrico.py`)

La app de escritorio **HuellasIntegrapp** (`HuellasHoja\`, WinForms C#; se distribuye en `https://integralogistica.com/integrapp/InstaladorHuellas.zip`) captura huellas con lector DigitalPersona (10 dedos × 4 muestras, validaciones de calidad/consistencia/duplicados del SDK DPFP) y las envía a este backend. El router existía desde siempre **pero nunca estuvo montado en `main.py`** — la app abría, capturaba y fallaba al guardar con 404. Montado como `ruta_biometria` (commit 28a6a4c, deploy Render, verificado en prod).

- **Endpoints** (`/biometria`): `POST /subir-imagen` (imagen PNG del dedo → optimiza WEBP 400×400 → bucket GCS `integrapp` en `Huellas/huella_{tenedor}_{indice}.webp`, upsert en `biometria`); `POST /guardar_completo` (plantillas base64 + URLs por dedo, upsert por `tenedor` = cédula); `POST /verificar` (devuelve plantillas para match local en el lector); `GET /capturar` (stub de prueba).
- **Blindaje**: `GOOGLE_APPLICATION_CREDENTIALS` faltante ya NO tumba el arranque (solo warning y falla en el momento del uso — mismo patrón tolerante de `vehiculos.py`); `.dict()` → `.model_dump()` (pydantic v2).
- **Consulta** (montada desde 2026-10-22, `/verificacion` en `consultar_biometrico.py`): chips de huellas en /revision, HV PDF (registro dactilar en hoja propia), columna «Huellas» en estudios por antigüedad.
- **Instalador todo-en-uno** (frontend, `integrapp-next/public/InstaladorHuellas.zip`, commit 7dabf3b): `Instalar.bat` instala runtime+driver del lector (MSI "DigitalPersona One Touch RTE 1.6.1", incluye `usbdpfp.sys`), copia la app a `C:\HuellasIntegrapp`, desbloquea archivos y crea el acceso directo — se publica solo con cada deploy del frontend (`public/` → `out/`).
- ⚠️ **TRAMPA**: el MSI de DigitalPersona FUERZA reinicio de Windows incluso en extracción (`msiexec /a`) o con `REBOOT=ReallySuppress` — jamás ejecutarlo en la máquina de desarrollo; para inspeccionar sus tablas usar WindowsInstaller COM `OpenDatabase(..., 0)` (solo lectura, seguro).

## Actualizaciones Recientes (2026-11-24)

### Nuevo módulo: Módulo Financiero (schema `fin` de Postgres)

Réplica interna del módulo financiero externo (`ModuloFinanciero-api/front`) DENTRO de integrappi — una sola factura de Render, cambios 100 % aditivos (nada toca Mongo ni `informe_guias_tms`).

- **Paquete aislado** `financiero/`: modelos (14 tablas en schema `fin`), servicios (máquinas de estado, consecutivos atómicos ON CONFLICT, bloqueo optimista 409, parser DIAN Excel/XML UBL, correos Resend fire-and-forget) y auth propia (`rutas/fin_auth.py`): acepta el JWT del login de IntegrApp y lo canjea por sesión de módulo de 12 h; el rol lo define `fin.usuarios` por correo (sin claves).
- **Routers** `rutas/fin_*.py` (prefix `/fin`, 65 rutas): requisiciones con OC automática `AAAA-386+` y calificación de proveedor, pagos urgentes de Tesorería, traslados (Presidencia), viajes (tarifa A/B/C enmascarada), facturas DIAN (carga Excel/ZIP, radicación, causación con asiento que cuadra, glosas), servicios públicos, cajas menores, adjuntos GCS (URL firmada), catálogos paginados, configuración, usuarios (CRUD + Excel), bitácora (+export), admin de registros y respaldo.
- **Migraciones**: instancia Alembic dedicada `fin_alembic/` (`alembic -c fin_alembic.ini upgrade head`); solo conoce el schema `fin`.
- **Siembra**: `python scripts/fin_semilla.py --admin <correo>` (catálogos 49k centros de costo, proveedores, presupuesto, personal de viajes + configuración).
- **Tests**: `tests/fin/` (86, SQLite con ATTACH AS fin).
- Documentación completa en `docs/financiero.md`. Front: grupo FINANZAS en `/Modulos` (9 rutas `/Financiero/*`).

### Módulo Financiero — 2.ª tanda (2026-11-24, post-F6)

- **Permisos finos por usuario**: `fin.usuarios.permisos` (JSONB, migración `0003_permisos_usuario`) guarda solo los overrides por sección; `require_seccion` los respeta en los GET de los 7 módulos (403). Defaults por rol en `services/permisos.py` (`DEFAULT_SECCIONES_POR_ROL`).
- **Alta simplificada**: `GET /fin/usuarios/candidatos` (perfil FINANCIERO de `baseusuarios`) alimenta el autocompletado; nombre y username se **derivan** del correo (nombre resincronizado desde Mongo en cada edición); el rol `admin` no se ofrece en pantalla y solo el Principal crea/asciende admins (403 para admin adicional).
- **WhatsApp de Otros Costos con interruptor por usuario**: campo `notificar_otros_costos` en `baseusuarios` (checkbox en GestionUsuarios); `_enviar_a_perfil` saltea a quien lo apagó.
- **Perfil FINANCIERO de IntegrApp**: aterriza en `/EleccionFinanciero` y `/Modulos` redirige a los perfiles micro-portal a su hogar (cambio en `integrapp-next`).

## Actualizaciones Recientes (2026-11-25)

### Conductores — CONDUCTOR con placa propia puede pasar a TENEDOR (autorizado por Seguridad)

`POST /conductores/{id}/cambiar-perfil` (`rutas/conductores.py`) se RELAJÓ y YA NO ES ANÓNIMO:

- **Autorización obligatoria**: el body exige `solicitante` que resuelva en `baseusuarios` con perfil **SEGURIDAD o ADMIN** (nuevo helper `_requiere_seguridad`, match por `usuario` upper o por `nombre` regex-i — el frontend envía `seguridadNombre`). 403 sin solicitante / perfil ajeno, 404 inexistente; `_rechazar_padrino` también aplica (PADRINO → 403).
- **CONDUCTOR → TENEDOR permitido con placas PROPIAS** (las que son `idUsuario` de la cuenta, 0..N): era el caso atrapado — el conductor se registró, inscribió SU placa y quería registrar más. Cada ficha propia queda auditada en `auditoriaVehiculo` con `accion:"perfil_tenedor"` + actor + fecha (helper local `_auditar_perfil_tenedor`, clon best-effort de `_registrar_auditoria`; mismo formato del script `migrar_conductor_tenedor.py`). Respuesta nueva: `placas_auditoria`.
- **CONDUCTOR con placas INVITADAS → 409**: si el cuenta es `idConductor`/`idConductor2` en fichas ajenas no puede ser TENEDOR (un tenedor no puede ser conductor invitado — `invitar-conductor` lo rechazaría para siempre); el mensaje lista las placas para desvincularlas primero.
- **TENEDOR → CONDUCTOR sin cambio**: sigue exigiendo 0 placas (propias ni invitadas), 409 si tiene.
- **`GET /conductores/buscar`** devuelve `placas_invitado` además de `placas_propias` — el front deshabilita la promoción con explicación en vez de descubrir el 409 al vuelo.
- **`GET /vehiculos/obtener-vehiculos`** devuelve `perfil` (el real de la cuenta, best-effort) — el panel del conductor refresca la cookie `conductorPerfil` sin re-login.

Front asociado (`integrapp-next`): tarjeta «🔎 Buscar cuenta y corregir su perfil» en `/revision/alta` (búsqueda libre, fuera del flujo de alta), «Corregir perfil» también en los resultados del paso 2, Swal direccional. Dep backend + frontend JUNTOS (el frontend nuevo manda `solicitante`; el backend viejo lo ignora → si se separa, frontend primero). Tests: `tests/test_cuentas_sin_vehiculo.py` (28 OK: autorización, promoción con auditoría, 409 por invitadas, idempotencia, buscar).

## Actualizaciones Recientes (2026-11-25, «poner en orden la casa»)

### Telemetría extendida a TODA la app (`rutas/telemetria.py`)

- **`EventoBeacon`**: `cliente_id` pasó a **opcional** (los beacons de la app general no lo llevan) y entra el campo **`modulo`** (máx 30, se guarda en MAYÚSCULAS o None). El portal Kabi sigue enviando `cliente_id` igual que siempre (100% retrocompatible).
- **`hora_col`** (int 0-23): hora del día en Colombia computada en el BACKEND a partir de `_hoy_colombia()` (no se confía en el reloj del cliente) — alimenta el análisis de horas pico. Eventos previos al cambio no lo traen (quedan fuera de `por_hora`, sin romperse).
- **`EVENTOS_VALIDOS`**: + **`accion`** (genérico; `detalle.accion` nombra la acción concreta: export_excel, crear_oc, buscar_solicitud…) y **`login`**. Índices nuevos: `(modulo, fecha_col)` y `hora_col`.
- **`GET /telemetria/resumen`**: param nuevo `modulo` y agregaciones nuevas **`por_modulo`** (los eventos legacy del portal Kabi se clasifican como `portal_<cliente_id>` vía `$ifNull`) y **`por_hora`**. Todo lo demás (kpi, por_dia, por_usuario, por_evento, por_pestana, por_cliente, audiencia, usuario_filtro) quedó igual → `/indicadores/uso-kabi` no cambió. Tests: `tests/test_telemetria_portal.py` (11).
- ⚠️ **Deploy backend ANTES que el frontend nuevo**: el beacon general contra un backend viejo cae en 422 silencioso (lo traga el `.catch`) y se pierden datos.

### Blindaje de perfiles + matriz con metadatos (`rutas/baseusuarios.py`)

- **Validación contra `PERFILES_VALIDOS`** en `POST /` (crear) y `PATCH /{id}/perfil` (antes aceptaban cualquier string → perfiles fantasma; 422 claro ahora). `_normalizar_perfiles_adicionales` ya validaba contra su set.
- **`PERFILES_META` + `GET /perfiles-meta`** (endpoint NUEVO; `/perfiles-disponibles` no cambia): lista `{perfil, grupo, etiqueta, descripcion, puede[], sin_acceso?}` — grupos OPERACIÓN / ANÁLISIS / FINANZAS / CLIENTES / SEGURIDAD / SOLO NOTIFICACIONES / ADMINISTRACIÓN / LEGADO. Alimenta el select agrupado de GestionUsuarios (el de crear usuarios dejó de ser una lista plana de siglas). OPERADOR lleva descripción que lo distingue de OPERATIVO; CLIENTE_FMC marcado `sin_acceso` (solo WhatsApp).
- **`CONDUCTOR` salió de `PERFILES_VALIDOS`** (F8): los conductores reales viven en la colección `conductores` con login propio. Auditoría (`scripts/auditar_perfiles.py`, solo lectura): 97 usuarios, **3 cuentas CONDUCTOR legado en baseusuarios, ninguna en `conductores`** — desactivadas las 2 activas con `scripts/desactivar_conductores_legado.py` (respaldo sin claves: `respaldo_conductores_baseusuarios_2026-11-25.json`; PRUEBA123 ya estaba inactiva). `loginConductor` queda como legado (valida `["CONDUCTOR","ADMIN"]` inline, no contra la lista). CLIENTE_FMC: 0 usuarios hoy, se conserva con etiqueta. OPERADOR: 1 usuario, en uso.

## Actualizaciones Recientes (2026-11-25, 3.ª tanda — control por-usuario de notificaciones)

### Correo de placas aprobadas y aviso de revisión: interruptor por usuario

Dos envíos masivos por perfil no tenían opt-out (y el de Seguridad además no filtraba por `activo`):

- **`notificar_placas`** (default True; perfil FINANCIERO): `_notificar_financieros_aprobacion` (`vehiculos.py`) saltea a quien lo tenga en False — el correo de placas aprobadas (informe financiero + certificaciones) ya no es «todos los financieros». Test: `tests/test_informe_financiero.py::test_opt_out_notificar_placas`.
- **`notificar_revisiones`** (default True; perfil SEGURIDAD): `enviar_notificacion_seguridad` y `_enviar_wa_seguridad` saltean a quien lo tenga en False; además el CORREO ganó el filtro de `activo` que solo tenía el WhatsApp (les llegaba a SEGURIDAD desactivados).
- Patrón idéntico a `notificar_otros_costos` (2026-11-24): `Optional[bool] = None` en `ActualizarDatosInput` (`baseusuarios.py`), escritura en `PATCH /{id}/datos`, default True en `modelo_usuario()`, skip `is False` en el envío. Dep **backend PRIMERO** (el frontend nuevo envía los campos; el backend viejo los ignora sin romper, pero los toggles no guardarían).

### Telemetría: desglose por módulo en por_dia/por_hora (9.ª tanda, 2026-11-25)

Cada cubeta de `GET /telemetria/resumen` en `por_dia` y `por_hora` ahora incluye **`por_modulo`** ({módulo: eventos}) para las barras apiladas de `/indicadores/uso-app`. Se agrupa por (fecha|hora, módulo clasificado con el mismo `$ifNull` de por_modulo) y se re-ensambla en Python (usuarios de la cubeta = unión de los de cada módulo). Claves fecha/eventos/usuarios intactas → `/indicadores/uso-kabi` (UsoPortalKP) no cambia. Tests: `tests/test_telemetria_portal.py` (11). ⚠️ Bug encontrado por los tests: una comprehension `for hora in sorted(x)` que usaba la variable `acc` FUGADA de la comprehension anterior daba valores del último día en todas las horas — iterar `.items()`. Dep backend PRIMERO que el frontend de la 9.ª tanda.

## Actualizaciones Recientes (2026-11-25, 10.ª tanda)

### Nuevo módulo: Apariencia — efectos de temporada (`rutas/apariencia.py`)

El ADMIN configura el efecto visual global de la app (navidad, halloween, fiestas patrias, celebración, san valentín, semana santa) desde `/Apariencia` del hub. Colección **`config_apariencia`** (1 doc: efecto + auditoría). `GET /apariencia` público con cache en memoria 60 s; `PUT` solo ADMIN (patrón `_resolver_usuario`/`_requiere`), valida contra `EFECTOS_VALIDOS` (422) e invalida el cache para efecto inmediato. Tests: `tests/test_apariencia.py` (5). Registrar en `main.py` (hecho). Dep backend PRIMERO que el frontend de la 10.ª tanda.

## Actualizaciones Recientes (2026-11-30)

### Segundo perfil ADICIONAL: VISUALIZADOR (por-USUARIO, portal «Mis Indicadores»)

Necesidad: varias personas tienen perfil FINANCIERO pero solo UNA debía ver los dashboards de «Mis Indicadores». Se resuelve con el mecanismo de `perfiles_adicionales` (patrón PADRINO 2026-10-15) — por-USUARIO, no por-perfil:

- `PERFILES_ADICIONALES_VALIDOS = {"PADRINO", "VISUALIZADOR"}` y nuevo mapa `ADICIONALES_REDUNDANTES_CON` en `rutas/baseusuarios.py`: VISUALIZADOR se descarta para ADMIN y VISUALIZADOR principal; PADRINO sigue descartándose para SEGURIDAD/ADMIN/PADRINO. `_normalizar_perfiles_adicionales` ahora filtra por-adicional (antes colapsaba TODO a [] para esos principales). El `PATCH /{id}/perfiles-adicionales` sigue siendo la fuente de verdad.
- `GET /indicadores-cliente/mis-indicadores` (`rutas/indicadores_cliente.py`): además del set de perfiles internos, entra quien tenga `'VISUALIZADOR' in perfiles_adicionales` del usuario resuelto en baseusuarios (mismo tratamiento: todos los dashboards publicados, sin `clientes_siscore`). Los demás endpoints del tablero solo gatean CLIENTE (no cambian).
- Asignación: checkbox «+ Visualizador» en GestionUsuarios (tabla + creación), endpoint PATCH que ya existía. FIX latente incluido en el frontend: el toggle de Padrino enviaba `[]` y borraba cualquier otro adicional — ahora preserva la lista.
- Tests: `tests/test_padrino.py` +4 (FINANCIERO+visualizador, redundancia ADMIN/VISUALIZADOR, ambos adicionales conservados — el orden es el enviado —, inválidos filtrados). Dep backend PRIMERO; el usuario marcado debe re-loguear para que la cookie `usuarioInfoPedidosCookie` traiga el adicional. Detalle frontend en `integrapp-next/README.md` (2026-11-30).

## Actualizaciones Recientes (2026-12-02)

### Blindaje OOM tras la caída del 1-dic (Render, plan 2 GB)

**Contexto**: el 1-dic ~17:21 el proceso superó el límite de 2 GB y el kernel lo mató (el log se corta sin traceback, en plena descarga de una planilla del bot). Métricas de Render: **espiga vertical 55%→100%**, no rampa → pico de concurrencia, no fuga. Coincidieron el arranque del Chromium del bot Siscore (400–700 MB instantáneos) + `/pedidos/cargar-masivo` (pandas duplicando el DataFrame) + 3–4 consultas de planillas apiladas esperando el lock, sobre un baseline de ~1,1 GB. Sin opción de subir de plan:

- **Cupo de consultas del bot** (`Funciones/bot_siscore.py`): `BotSessionManager` gana un semáforo `SISCORE_BOT_SOLICITUDES_SIMULTANEAS` (default 3 = 1 en ejecución + 2 en cola); por encima, `consultar()` lanza `BotOcupadoError` y `POST /siscore/consultar-planillas-bot` responde **429** con mensaje humano. Antes los requests se apilaban en el threadpool esperando hasta 300 s cada uno.
- **Instrumentación de memoria**: módulo nuevo `Funciones/mem_info.py` (`mem_info()`: VmRSS/VmPeak de /proc, fallback getrusage; `rutas/banco.py` delega en él su `_mem_info`). El tick de `sync_v3` (cada 30 s) imprime `RSS=… MB, pico=… MB`; el bot loguea RSS al crear/cerrar sesión y un **contador de páginas abiertas** tras cada consulta (detector de fugas de popups: si crece consulta a consulta, hay fuga de pestañas).
- **Red anti-Chromium-zombi**: `_cerrar_recursos` se tragaba las excepciones del `close()` — un fallo dejaba el navegador vivo filtrando cientos de MB (vector de fuga por re-login cada TTL de 15 min). Ahora `_pids_chromium_hijos()`/`_matar_chromium_huerfanos()` (escaneo de /proc, hijos directos del proceso) aplican SIGKILL a lo que sobreviva. No-op en Windows.
- **`cargar-masivo` sin duplicar el DataFrame** (`rutas/pedidos.py`): la normalización pasa de `df.fillna("").astype(str).applymap(str.strip)` (3 copias completas del frame en RAM + FutureWarning) a conversión **columna a columna**.

⚠️ Dep SOLO backend. El 429 del bot es nuevo: el frontend lo mostrará como error de consulta — si algún flujo consulta en ráfaga, hay que reintentar. Logs ganan `RSS=…` cada 30 s (ruido esperado).

## Actualizaciones Recientes (2026-12-04)

### Fix: 8 tests de fin fallaban por contaminación de sesión en pytest

`tests/fin/test_admin.py::TestUsuarios` (5) y `tests/fin/test_permisos_finos.py::TestOverridesPorUsuario` (3) fallaban **solo al correr tras el resto de la suite** (en aislamiento pasaban): otros módulos de test parchean `bd.bd_cliente` con un `MagicMock` a nivel de módulo y esa contaminación persiste en la sesión de pytest — al llegar los tests de fin, `_nombre_desde_baseusuarios()` recibía de `find_one()` un mock truthy cuyo `.get("nombre").strip()` era otro mock, colándose hasta el INSERT/UPDATE de `fin.usuarios` (`sqlite3.ProgrammingError: type 'MagicMock' is not supported`).

- `rutas/fin_usuarios.py` `_nombre_desde_baseusuarios()`: además de excepciones, **filtra respuestas que no sean `dict`** → None → el llamador usa su fallback (`req.nombre` o el correo).
- `/fin/usuarios/candidatos`: el loop del cursor salta documentos que no sean `dict` (mismo vector; con el mock el `for` reventaba fuera del `try`).
- Suite: **1248 OK, 0 fallos** (antes 1239+8). La causa raíz (patches de módulo que sangran entre tests) sigue viva — si otra ruta lee Mongo en un test de fin, blindarla igual.


## Actualizaciones Recientes (2026-12-09)

### SolicitudVehiculos/HistoricoPedidos — nuevo campo `valor_planeado_medical` (solo FRESENIUS MEDICAL CARE)

**Cálculo**: `valor_planeado_medical = cajas de FMC que lleva el vehículo × VALOR_CAJA_MEDICAL` (default **$15.395**). Las cajas se cuentan de los `registros_detalle` con `Cliente Origen` = FRESENIUS MEDICAL CARE (normalizado, mayúsculas/tildes); en fusiones suma las de cada original embebido en `fusion_info.datos_originales`; sin detalle, usa las `piezas` de la planilla si su cliente origen es FMC. Si el vehículo no lleva cajas de FMC → campo `null`.

**Variable de entorno**: `VALOR_CAJA_MEDICAL` en el `.env` (Render). Cambiarla surte efecto sin re-desplegar el frontend (el front la consulta en `GET /siscore/config-valor-planeado` para calcular filas aún no guardadas).

**⚠️ Congelado al guardar, NO on-the-fly**: el valor se calcula y persiste AL GUARDAR (`guardar-busqueda` — crear/re-consultar/fusionar —, `guardar-solicitud`/`actualizar-solicitud`, `dividir-fusion`, `dividir-consecutivo`, `unir-carros`). Si la tarifa cambia en el futuro, lo ya guardado QUEDA como quedó; los históricos previos a esta fecha no traen el campo y el frontend muestra «—» (a pedido del área, el pasado no se recalcula).

**Frontend**: columna «Vl. Planeado MC» a la derecha de «Diferencia» en las tablas de SolicitudVehiculos (Solicitudes Pendientes y Resultados) e HistoricoPedidos (ordenable, `vl_medical`), campo en el modal «Editar/Ver Planilla» (solo lectura, sección FLETES) y en el modal de detalle del Histórico junto a «Diferencia»; también en los Swal de Aprobar/Devolver. Los movimientos a histórico insertan el documento completo → el campo viaja solo.

Archivos: `rutas/siscore_consultas.py` (helpers `_cajas_cliente_medical`/`_calcular_valor_planeado_medical`, endpoint de config, persistencia en 6 writer), `integrapp-next/src/app/SolicitudVehiculos/page.tsx` (espejo `cajasMedical`, state `valorCajaMedical`), `integrapp-next/src/Paginas/HistoricoPedidosP/index.tsx`. **Deploy backend + frontend JUNTOS.**

### HistóricoPedidos — columna «Vl. Planeado MC» en el Excel; PedidosCompletados — modal de trazabilidad (2026-12-09, 2.ª tanda)

- **Excel del histórico** (`POST /siscore/historico/exportar-excel`, hoja «Historico Pedidos»): nueva columna **«Vl. Planeado MC»** junto a «Diferencia» (formato moneda, verde; vacía en históricos previos al cambio). La hoja «Detalle por Pedido» no cambia.
- **PedidosCompletados — consecutivo clicable**: al hacer clic sobre el consecutivo del vehículo se abre un modal con **info del vehículo**, **trazabilidad del flujo** (registrado por, solicitó ajuste, ajustó destino, autorizado por + fecha, actualizó pedido Vulcano — con **nombres resueltos** de baseusuarios), **historial de reaperturas** (deduplicado) y **comentarios/observaciones de cada pedido**. El botón **«Reabrir en Pedidos» (solo ADMIN) vive ahora dentro de ese modal** (antes estaba junto al consecutivo en la tabla).
- Nuevo endpoint: `GET /pedidos/trazabilidad-vehiculo?consecutivo_vehiculo=…` (lee `pedidos_completados` con fallback a `pedidos`; mismo alcance de lectura que el listado). Archivos: `rutas/pedidos.py`, `TablaPedidosCompletados.tsx` + su CSS, `apiPedidos.tsx`. **Deploy backend + frontend JUNTOS.**

## Actualizaciones Recientes (2026-12-11)

### 🔐 Fortalecimiento de seguridad: JWT en CRUD baseusuarios, reset robusto y routers operativos con token

Auditoría defensiva completa (backend + frontend). Los módulos `fin_*` y `seguridad_estudios` ya estaban bien protegidos; el resto autenticaba por **afirmación del cliente** (el parámetro `usuario=` del frontend). Tres rondas en un mismo deploy — detalle completo en `documentacion/CHANGELOG.md` [2026-12-11]:

**1. CRUD y recuperación (`rutas/baseusuarios.py`)**
- Dependencia `_requiere_admin_baseusuarios` (JWT + ADMIN) en los 13 endpoints administrativos → **muere la auto-elevación a ADMIN** (`POST /` público que aceptaba perfil ADMIN, `PATCH /{id}/perfil`, cambio de claves…). Públicos a propósito: `/perfiles-meta`, `/perfiles-disponibles`, `/despachadores`, logins, token, recuperación.
- Reset rehecho al modelo de `seguridad_estudios`: **6 dígitos `secrets`, solo hash bcrypt (`recovery_code_hash`), 15 min, 5 intentos, cooldown 60 s**; el oráculo `/validarCodigoRecuperacion` ya no da intentos ilimitados y los códigos legacy en claro quedan inválidos. FIX `re.escape` en `loginseguridad` y `/recuperar/*`.
- `rutas/aut2.py`: GET/PUT/DELETE `/usuarios/{id}` solo cuenta propia; `bd/models/usuario.py` sin `clave` en respuestas.

**2. Superficies abiertas**
- **`/tusdatos` entero con ADMIN** (mata `/proxy/{ruta}` con credenciales Basic y `POST /token`); helpers internos intactos para `estudios_automaticos`.
- `/debug/*` con ADMIN; `/ip` enmascara `usuario:clave@`; `/env` sin previews.
- `/docs` `/redoc` `/openapi.json` **off en Render** (reactivar: `HABILITAR_DOCS=1`; local intacto).
- `.dockerignore`: +`tok_tmp.txt`, `respaldo_*.json`, `tests/`, `TUSDATOS/`, `documentacion/`, `*.xlsx`; **quitada la exclusión de `bd/`** (la imagen no arrancaba sin `bd.bd_cliente`).

**3. Routers operativos con identidad del token (patrón ContextVar)**
- `_actor_desde_token` (dependencia de router) valida el Bearer y setea `_actor_oc`; `_resolver_usuario()` lee el ContextVar y **IGNORA el `usuario=` del cliente**; `_resolver_usuario_bd` queda de fallback para módulos no migrados y tests.
- Migrados: **`otros_costos.py`** (completo), **`cuentas_placa.py`**, **`indicadores_cliente.py`** (`consulta-guia` era ANÓNIMO), **`telemetria.py`** solo `/resumen` (beacon `/evento` abierto a propósito).
- **JWT 20 min → 12 h** (`JWT_EXPIRE_MINUTES` default 720); la dependencia re-valida `activo` en BD en cada request.

**Tests**: +20 (incl. suplantación `usuario=ADMIN.X` con token OPERATIVO → perfil OPERATIVO); suite **1287 OK**. **Deploy backend + frontend JUNTOS (obligatorio)**. Pendiente: rotar secrets (provisos comprometidos) y ronda 4 (`vehiculos`, `conductores`, `citas_entrega`/`novedades_ot`/`apariencia`, `sync_v3`, firma webhook WA, biometría).

## Actualizaciones Recientes (2026-12-15)

### Nuevo router: FMC Planeación de Entregas (`/fmc/planeacion`) — tablero por CEDI, mover entregas y generar el mes siguiente

Herramienta para que el equipo Integra equilibre la carga de entregas FMC por día y por CEDI (continúa el módulo `fmc` del 2026-12-14). Router **propio** `rutas/fmc_planeacion.py` (prefix `/fmc/planeacion`, tag «FMC Planeación», `Depends(_actor_desde_token)`) — separado de `fmc_pacientes.py` para no pelear con su catch-all `GET /{cedula}`. **Solo `PERFILES_PROG`** (importado de fmc_pacientes: CLIENTE_FMC → 403 en todo).

**Endpoints** (5):
- `GET /tablero?mes=AAAA-MM&cedi=` — el mes COMPLETO (todos los días, fines de semana con 0) con conteos por día/CEDI y el detalle de pacientes (`id, cedula, nombre, ruta, cedi, estado, nota`; zona vía `JOIN pacientes LEFT JOIN divipolas`, sin catálogo agrupa `SIN CEDI`), más `topes` y `festivos` del mes. Una sola query alimenta gráficos + calendario + avisos del drag. Excluye `estado='CANCELADA'`. 422 si el mes no es `AAAA-MM` (vacío = mes actual).
- `GET /topes` / `PUT /topes {cedi, tope}` — tope de pacientes/día por CEDI en tabla nueva **`fmc.topes_cedi`** (DDL idempotente anexado a `_DDL_FMC`; `0 = sin tope`). El tope es **advertencia, NO bloqueo** (la decisión sigue siendo de la persona). Auditoría `edicion` con `origen: "topes"`.
- `POST /mover {id, fecha_nueva}` — mueve UNA entrega (drag & drop del tablero): colisión UNIQUE(cedula,fecha) → **409**; estado → REPROGRAMADA (salvo ENTREGADA, que no se mueve); nota prefijada `Movido en planeación: DD/MM → DD/MM.`; auditoría `edicion` con diff + `origen: "planeacion"`; y **después** recomputa el conteo del CEDI destino y devuelve `advertencia` (200) si supera el tope («Atención: FUNZA queda con 41 pacientes el 2027-01-06 (tope 40)…») — el CEDI se muestra POR NOMBRE (`_nombre_cedi`: CO04→BARRANQUILLA… CO09→MEDELLIN).
- `POST /generar-mes {mes_base, aplicar, nota}` — crea las entregas del mes siguiente: **mismo día del mes**, recortado a fin de mes si hace falta (31/ene→28/feb), y si cae **domingo o festivo colombiano** → siguiente día despachable (puede cruzar de mes: 28/feb domingo → 01/mar). **SÁBADOS SÍ se despachan** (decisión del usuario; si cambia, solo se toca `_es_despachable`). `aplicar=false` = **dry-run** (lista `a_crear` con `motivo` por fecha corrida/recortada + `omitidas` por ya existir/paciente inactivo + resumen); `aplicar=true` inserta con `execute_values` + `ON CONFLICT (cedula, fecha_entrega) DO NOTHING RETURNING cedula` (contar las RETURNING = creadas reales) y audita `carga_masiva` con `origen: "generar_mes"`.
- La **semilla del mes** (Excel cédula + fecha DD/MM/AAAA) NO se duplica: entra por el `POST /fmc/pacientes/programacion/importar-excel` existente.

**Festivos reutilizados** de `rutas/indicadores_cliente.py` (`_festivos_colombia`, dinámicos por año con caché). ⚠️ NO usar `_es_habil` de ahí (excluye sábados): helper propio `_es_despachable` (solo domingos+festivos). Funciones puras testables: `_es_despachable`, `_siguiente_dia_despachable`, `_fecha_siguiente_mes` (devuelve `(fecha, motivo)`, el motivo alimenta el dry-run), `_festivos_rango` (dic→ene cruza año).

**Registro**: `from rutas.fmc_planeacion import router as ruta_fmc_planeacion` + `app.include_router(ruta_fmc_planeacion)` en `main.py` (justo después de fmc_pacientes).

**Tests**: `tests/test_fmc_planeacion.py` (20): fechas puras (sábado NO corre, domingo→lunes, festivo, Viernes Santo, 31/ene→28/feb domingo→01/mar, cruce de año), `_parsear_mes` 422, permisos 401/403 (CLIENTE_FMC en los 5 endpoints), 409 colisión, 404, misma fecha sin cambios, forma del tablero (agrupación por día/CEDI + `SIN CEDI` + festivos) con cursor de COLA (`CursorCola`: cada fetchone/fetchall consume el siguiente resultado inyectado). **Deploy backend PRIMERO**. Posdeploy: E2E con datos marcados (`E2E`) — ⚠️ el PG de Render tiene datos REALES.

### (2026-12-16) Planeación: mover por LOTE con cantidad, semilla solo ADMIN/ANALISTA y flujo del paciente nuevo

- **`POST /mover-varios {fecha_origen, fecha_destino, ruta?, cantidad}`** — la persona arrastra UN chip y el sistema le pregunta **cuántos pacientes mover**: se mueven esa cantidad de la **misma ruta** del día origen (orden alfabético; excluye CANCELADAS/ENTREGADAS y a quienes ya tienen entrega el destino → `omitidas_colision`). Auditoría `edicion` **por paciente** con `origen: "planeacion_lote"` (el historial de cada cédula lo registra). Respuesta: `{mensaje, movidas, disponibles, omitidas_colision, detalle[≤200], advertencias[]}` — advertencias de tope por CEDI del día destino, no bloquean.
- **Semilla restringida**: refactor del importador — la lógica de `POST /programacion/importar-excel` vive ahora en `_importar_programacion_impl(contenido, nombre, info, origen="")` (fmc_pacientes.py, misma ruta/contrato; `detalle.origen` en auditoría cuando un flujo la llama con etiqueta). Nueva `POST /fmc/planeacion/importar-semilla` (mismo Excel CEDULA+FECHA+NOTA) **solo `PERFILES_SEMILLA` = ADMIN/ANALISTA** (decisión del usuario: la semilla NACE los datos del mes, una sola vez; el equilibrio se hace arrastrando). Nueva `GET /fmc/planeacion/ultima-semilla` → `{encontrada, fecha, actor, archivo}` (busca en auditoría `detalle->>'origen' = 'semilla'`) — el front avisa «ya se subió una el X por Y» antes de otra carga. Política recomendada: **una subida por mes** al arrancar la planeación (el upsert hace inofensiva una re-carga, pero no es el medio para editar).
- **Tests**: +7 en `tests/test_fmc_planeacion.py` (lote feliz con colisión, sin candidatos, 422s, 403 semilla CLIENTE_FMC, no-Excel 422, última-semilla vacía) — suite FMC 52 OK. Deploy backend PRIMERO.

### (2026-12-16, 2) Autoasignación: todo paciente NACIDO entra a su ruta (día con menos pacientes)

Regla del usuario: al crear un paciente (modal `/crear` —incluido el portal del cliente— o importador Excel), si su **ruta ya se atiende**, se agenda **solo** al día con **MENOS pacientes** de esa ruta — el caso típico son las urbanas divididas en varios días del mismo mes. Si la ruta no tiene días agendados (hoy → +62 días), **no se inventa nada** (None): la primera fecha la pone Integra por las vías normales.

- **`bd/bd_fmc.py`**: `_elegir_dia_ruta(dias)` (puro: del PRIMER mes con días, el de menos pacientes; empate → el más temprano), `_autoasignar_fecha_ruta(cur, cedula, divipola, info)` (modal: ruta del catálogo → `_SQL_DIAS_POR_RUTA` → INSERT `estado='PROGRAMADA'` con nota «Asignado automáticamente…» + auditoría `programacion` con `origen: "autoasignacion_ruta"` — misma transacción del alta) y `_autoasignar_lote(cur, nuevos, info)` (Excel: 3 queries + `execute_values` + UN evento; los conteos se incrementan EN MEMORIA para repartir varios nuevos de la misma ruta).
- **`POST /fmc/pacientes/crear`** devuelve `fecha_autoasignada` (ISO o null); el importador de pacientes llama al lote tras el INSERT batch y lo resume en auditoría (`flujo: "excel_pacientes"`).
- **Front** (`FmcPacientesP`): el Swal de «Paciente creado» informa el día asignado («el día con menos pacientes de su ruta») o que la ruta aún no tiene días.
- Tests: +4 (`TestAutoasignacionRuta` en test_fmc_pacientes) — suite FMC 56 OK. Deploy backend PRIMERO.

### (2026-12-16, 3) Planeación: filtro por RUTAS del alcance CEDI

- `GET /tablero` gana `ruta` (lista separada por coma; case-insensitive) que acota días/conteos al conjunto elegido, y devuelve `rutas`: las rutas DISTINTAS del **alcance CEDI** (si `cedi=FUNZA`, solo las rutas de FUNZA) **sin** aplicar el filtro de ruta — así el dropdown siempre ofrece todo el alcance. Filtrado en Python (la query sigue siendo una sola, por CEDI).
- Tests: +1 (filtro por ruta + `rutas` con el alcance completo) — suite FMC 57 OK. Deploy backend PRIMERO.

### (2026-12-16, 5) Día ampliado + mover por CIUDAD

- `GET /tablero` ahora trae el **`municipio`** de cada paciente (del catálogo, `COALESCE(NULLIF(z.municipio,''),''))` — alimenta la vista de ciudades por ruta.
- `POST /mover-varios` filtra por **RUTA y/o CIUDAD**: nuevos campos `municipio`, `sin_ruta`, `sin_municipio` (los grupos «SIN RUTA»/«SIN CIUDAD» necesitan flag propio porque el string vacío significa «no filtrar»). Mensaje del 0-movidas nombra el grupo elegido.
- Tests existentes 57 OK (filas fake actualizadas con municipio; proyección defensiva con `.get`). Deploy backend PRIMERO.

### (2026-12-16, 12) Niveles de acceso: OPERATIVO/CONTROL visualizadores; COORDINADOR = ANALISTA

- **`PERFILES_EDICION` = {ADMIN, ANALISTA, COORDINADOR}** en `mover`, `mover-varios`, `generar-mes` y `PUT /topes` (403 para OPERATIVO/CONTROL/CLIENTE_FMC). **`PERFILES_SEMILLA` = {ADMIN, ANALISTA, COORDINADOR}** (el coordinador quedó igual que el analista) en `importar-semilla` y `ultima-semilla`. `GET /tablero` y `GET /topes` siguen para todo PERFILES_PROG — OPERATIVO y CONTROL VEN el tablero y pueden exportar (el Excel se arma en el cliente), sin escribir nada.
- Front: `esEditor` (ADMIN/ANALISTA/COORDINADOR) gobierna el menú ⋮ (visualizadores solo ven «Descargar planeación» y «Auditoría») y `soloLectura` desactiva drag & drop en `TableroCalendario` y `ModalDiaAmpliado` (chips no arrastrables, sin zonas de soltar; el modal ampliado muestra «Vista de solo lectura»). Hint distinto por nivel.
- Tests: +2 (OPERATIVO ve tablero 200 pero 403 en los 5 endpoints de escritura; COORDINADOR tablero 200, semilla pasa permisos y última-semilla 200) — suite FMC 59 OK. Deploy backend PRIMERO.

### (2026-12-16, 13) Excel de planeación con la ficha del paciente

- `GET /tablero` trae ahora también `sede`, `direccion`, `divipola` y `celular` del paciente (proyección defensiva `.get`).
- Hoja «Detalle» del Excel reordenada y completa: **Fecha despacho en DD/MM/AAAA**, Día, No despachable, **Cédula, Nombre, Sede, Dirección, Celular**, CEDI, Ruta, Ciudad, Divipola, Estado, Nota. Tests 59 OK. Deploy backend PRIMERO.

### (2026-12-16, 14) NUEVO — Indicadores de Otros Costos (`GET /otros-costos/indicadores`)

Tablero de gestión del flujo por **área** (Operativo, Aprobación, Trámite Vulcano, Pago): qué tiene pendiente cada área, cuánto tarda cada tramo y dónde está el cuello de botella. Router propio `rutas/indicadores_otros_costos.py` que reutiliza por import `_actor_desde_token`/`_resolver_usuario`/`_requiere`/colecciones de `otros_costos` (sin dependencia circular). Un solo endpoint con 3 secciones:

- **`pendientes`** — foto de HOY sobre `otros_costos`, SIN rango ni cliente: cola por área con antigüedad (días calendario + hábiles), `valor_pendiente` y las 5 más antiguas. Clasificación: borrador/devuelta→operativo (devuelta corre desde `devolucion_info.fecha`); pendiente_aprobacion→aprobación (desde el ÚLTIMO evento `envio_aprobacion`); aprobado+`tramite_vulcano=pendiente`→trámite; aprobado+`ok`→pago. Vista GLOBAL (sin `_scope_lectura` — si cada perfil viera solo su bandeja, el cuello sería invisible); proyección SIN datos bancarios ni adjuntos.
- **`tiempos`** — pagadas del `historico_otros_costos` cuyo `pago.fecha_pago` cayó en el rango (default 90 días, tope 730 → 400; límites por día Colombia con `_OFFSET_COLOMBIA`). Tramos desde la trazabilidad: envío→aprobación usa el ÚLTIMO envío ≤ aprobación (una devolución reinicia); trámite = último evento `tramite_vulcano` ≤ pago (cubre reversión ok→pendiente→ok); promedio/mediana/n por tramo + serie mensual del ciclo. Docs viejos sin campo → tramo fuera del promedio (n real), nunca 500.
- **`devoluciones`** — rework del rango: `con_devolucion`, eventos, rechazadas actuales, ciclo con vs sin devolución y `por_rol`.

⚠️ **Registrado en `main.py` ANTES que `ruta_otros_costos`**: si no, el catch-all `GET /otros-costos/{consecutivo}` se come `/otros-costos/indicadores` (hay test que lo verifica). Perfiles: los 7 del módulo (VISUALIZADOR → 403). Helpers puros (`_clasificar_pendiente`, `_tramos_doc`) testeables sin Mongo; consultas con `asyncio.to_thread`+`gather`. Tests `tests/test_indicadores_otros_costos.py` (13, matcher propio porque el del stub no soporta rutas punteadas ni `$gte/$lt`). **Deploy backend PRIMERO** (el front consume el endpoint nuevo).

### (2026-12-16, 15) Bandeja y Excel de Otros Costos por ÁREA (`?area=`)

La bandeja dejó de filtrar por `estado` y filtra por **área del flujo** (quién tiene la pelota). `_filtro_area_oc(area)` compone el criterio con `estado`+`tramite_vulcano`+`devolucion_info.etapa` (mismo del tablero): `operativo` = borrador ∨ devuelta-al-creador; `aprobacion` = pendiente_aprobacion; `tramite` = aprobado-sin-OK ∨ devuelta-al-trámite; `pago` = aprobado+`ok`. Área inválida → 400. Se compone con el scope del perfil vía `$and` (nadie bypassée su bandeja).

- `GET /otros-costos/` y `POST /exportar-excel` ganan `area` (`ExportarExcelRequest.area`); `_construir_filtro_listado(..., area=)`. El backend VIEJO ignora el param (deploy front primero es inocuo pero no filtra) → **deploy backend PRIMERO**.
- ⚠️ Trampa del conteo: el Excel abre **una fila por CONCEPTO de costo** (comportamiento histórico, ver `exportar_excel`), no una por solicitud — 105 solicitudes del área pago = 167 filas si varias traen 2+ conceptos. No es error ni divergencia con el tablero (que cuenta solicitudes).
- Tests `tests/test_area_bandeja_otros_costos.py` (9: criterio puro + end-to-end con `$or`/`$ne` en el matcher). Verificado contra datos reales.

### (2026-12-16, 16) FIX `/telemetria/resumen` OperationFailure 292

`GET /telemetria/resumen` con un rango de un mes → 500 `Exceeded memory limit for $group` (code 292): la agregación de `por_usuario` hacía `$push` de UN elemento por evento (`evs`/`dias_evs`) y superaba los 100 MB. Misma lección del fix de rangos largos de Pedidos (2026-08-06):

- `por_usuario` reescrito a 3 agregaciones slim SIN `$push`: base por usuario, conteos `$sum` por (usuario, evento) y por (usuario, fecha) — nada viaja por evento. Contrato de respuesta IDÉNTICO (`por_evento`, `por_dia` por usuario, orden por eventos desc).
- `allowDiskUse=True` en TODAS las agregaciones del resumen (por_dia, por_evento, por_pestana, por_cliente, por_modulo, por_hora, por_dia_perfil, sesiones).
- Fake de `tests/test_telemetria_portal.py`: `aggregate(pipeline, *a, **k)` + despacho de los 2 `$group` nuevos (⚠️ el {usuario, fecha} se prueba ANTES que el {fecha, modulo}). Suite 13 OK. Deploy SOLO backend.

### (2026-12-16, 17) Indicadores OC: tramos rotulados por ÁREA

Regla del usuario: el gráfico «Duración promedio» debe nombrar la etapa por su **ÁREA** — Operativo, Aprobación, Trámite Vulcano y Pago (los mismos nombres de las tarjetas de pendientes y los tabs; no el tramo técnico «Trámite → Pago» ni el rol). `ETAPAS` lleva el área como `etiqueta` y cada etapa gana `detalle` con el tramo que mide y quién lo ejecuta (ej. «Trámite OK → pago registrado (lo registra Financiero)») — el tooltip del gráfico y la frase del cuello lo muestran. La clave del contrato NO cambia (`creacion_envio`, `tramite_pago`, …), solo el texto. Test actualizado (etiquetas «Pago»/«Aprobación»/«Trámite Vulcano» + rol en el detalle).

### (2026-12-17) Planeación: alcance máximo de 3 DÍAS DESPACHABLES por movimiento

Regla del usuario: mover una entrega a más de **3 días despachables** de distancia de su fecha actual queda **prohibido** (del 5 al 9 de enero 2027 son 4 despachables → 422). **Los domingos y festivos del rango NO cuentan** (mismo día, ajuste): cruzar un domingo largo (jue 7 → lun 11 = 3 despachables) SÍ se puede. Cálculo `_distancia_despachable()` (puro, reusa `_es_despachable` + `_festivos_rango`: camina de a 1 día, cuenta pasos despachables, excluye origen e incluye destino) + `_validar_distancia()` en `rutas/fmc_planeacion.py`, aplicado en **`/mover`** (contra la fecha ACTUAL de la entrega) y **`/mover-varios`** (origen vs destino) — 422 con mensaje que dice los días despachables. ⚠️ NO aplica a `/fmc/pacientes/programacion/editar`, `planificar-divipola` ni `generar-mes` (flujos de planificación original, no de ajuste fino). Tests: `test_mover_mas_de_3_dias_422`, `test_mover_varios_mas_de_3_dias_422` (4 despachables → 422 adelante y atrás; borde de 3 exactos pasa) y `test_mover_varios_domingo_no_cuenta` (domingo 10-ene y festivo 1-ene descuentan). El frontend bloquea el drop antes de viajar con la misma aritmética (ver `integrapp-next/README.md` 2026-12-17, 9).

### (2026-12-28) Nuevo router: FMC Ejecución V3 (`/fmc/ejecucion-v3`) + espejo PostgreSQL acumulado de la colección Mongo `v3`

Submódulo del módulo FMC (continúa `fmc` 2026-12-14/15): compara cada pedido V3 contra la PLANEACIÓN por ruta y contra el cumplimiento de entrega real. Router propio `rutas/fmc_ejecucion_v3.py` (prefix `/fmc/ejecucion-v3`, tag «FMC Ejecución V3», `Depends(_actor_desde_token)`), `PERFILES_LECTURA = {ADMIN, OPERATIVO, CONTROL, COORDINADOR, ANALISTA}` (sin CLIENTE_FMC: dato operativo multi-CEDI). Registrado tras `ruta_fmc_planeacion`.

**Espejo PG** (DDL idempotente anexado a `_DDL_FMC` en `bd/bd_fmc.py`): `fmc.v3_cargas` (lote por carga: usuario, origen `sync|api|excel`, total_pedidos, mes_referencia) + `fmc.v3_pedidos` (ACUMULADO por carga; índices fecha_preferente/divipola/codigo/id_carga). Hook compartido `Funciones/v3_pg.py::guardar_v3_en_postgres(documentos, usuario, origen)`: UNA transacción (carga → `execute_values` pedidos → auditoría `accion='carga', entidad='v3_pedidos'`), **tolerante** (try/except global → `{'ok': False}`, nunca rompe el flujo Mongo). Tres puntos de llamada: `sync_api_v3._ejecutar_sync_v3_interno` (tras `insert_many`, resultado viaja en `resultado['postgres']`), `pedidos_v3.cargar-desde-api-stream` y `cargar-masivo-stream` (clave `postgres` en el evento SSE final). ⚠️ Trampas: `INSERT ... VALUES (..., NULL)` NO dispara el DEFAULT de columna NOT NULL (fecha_carga se resuelve en Python con `_a_timestamp`); `_conexion()` sin `cursor_factory` devuelve tuplas (`fetchone()[0]`, no `['id']`); **divipola de 7 dígitos → zfill(8) antes de guardar** (`_normalizar_divipola`, regla del usuario: 5250000→05250000; también se aplica en `_clasificar` como red de seguridad para cargas viejas ya guardadas).

**Clasificación** (`_clasificar(pedido, fechas_por_ruta, divipolas, hoy)`, dos dimensiones ortogonales):
1. *vs planeación por ruta*: mapa `divipola→(ruta,cedi)` + UNA query de fechas por ruta del rango mes±1 (`programacion_entregas JOIN pacientes JOIN divipolas`, estado ≠ CANCELADA). `EN_RUTA` (preferente ∈ fechas de su ruta del MES CALENDARIO DEL PEDIDO) · `FUERA_DE_RUTA_LOGICA` (más cercana, empate → fecha anterior, Δ con signo) · `SIN_RUTA_MAPEADA` · `SIN_PLANEACION` · `SIN_FECHA_PREFERENTE`. **URBANO** (regla del usuario): solo coincidencia, Δ null, fuera de distribucion_delta/delta_promedio.
2. *entrega vs tiempo* (`fecha_entrega` del TMS): `ENTREGADO_A_TIEMPO` (entrega ≤ preferente, entrega temprana cuenta) · `ENTREGADO_TARDE` (días atraso) · `VENCIDO_SIN_ENTREGAR` (preferente < hoy sin entrega, días vencido) · `EN_TIEMPO` (días restantes).

**Endpoints**: `GET /cargas` (lotes DESC) · `GET /pedidos` (mes default hoy Bogotá, `id_carga` 0=última con pedidos del mes, filtros cedi/ruta/estado/tipo_ruta(URBANO|OTRAS)/entrega/q(código, cliente o divipola) aplicados POST-clasificación por `_filtrar_pedidos` — compartido con /resumen; respuesta con `por_estado`, `por_entrega`, `rutas_disponibles`/`cedis_disponibles` EN CASCADA por tipo_ruta+cedi, paginación en memoria) · `GET /resumen` (MISMOS filtros: KPIs/gráficos reflejan la tabla; kpi con las 5 claves `ent_*` SIEMPRE presentes vía `_kpi_vacio` — un undefined tumbó el frontend; `por_cedi`, `top_rutas_fuera` con delta_promedio null para urbanas, `distribucion_delta` sin rango 0, `serie_diaria` con entregados/vencidos, `evolucion_cargas` por mes).

El botón «Actualizar V3» del frontend reusa `cargarPedidosV3DesdeApiStream` de apiPedidosV3 (sin endpoint nuevo). **Deploy backend PRIMERO** (DDL + hooks + router), luego frontend.
