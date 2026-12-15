# Changelog - Integra Sistema de Gestión

Todos los cambios notables del proyecto se documentan en este archivo.

## [2026-12-15] - «Empresa Satelital» pasa de texto libre a select con catálogo + «Otra»

- **Ficha del vehículo** (`integrapp-next/src/Componentes/Datos/index.tsx`): el campo `vehEmpresaSat` ahora es un **select con catálogo** (SATRACK, SIMÓN MOVILIDAD, DETEKTOR, GEOTAB — los proveedores con más flota en la base) y opción **«Otra»** que despliega texto libre — reutiliza el componente `SelectConOtra` existente (mismo patrón que EPS/ARL). Cierra la fuente de los 424 typos de SATRACK corregidos hoy.
- Comportamiento: un valor histórico fuera del catálogo se muestra solo en modo «Otra» (editable, no se pierde); lo digitado se guarda tal cual, sin prefijos.
- Sin cambios de backend: el campo sigue siendo un string en Mongo.
- Deploy: SOLO frontend.

---

## [2026-12-15] - Normalización de `vehEmpresaSat` en producción (SATRACK)

- El campo de empresa satelital de la colección `vehiculos` tenía ~30 typos de SATRACK (SATRAK ×132, SATRAC ×20, SATRA ×5, SATRAKC ×6, STRACK ×7, WWW.SATRACK.COM ×4, razones sociales completas, espacios finales…). **415 vehículos corregidos a `SATRACK`** con `scripts/normalizar_empresa_satelital.py` (dry-run por defecto, `--aplicar` ejecuta; comparación `strip().upper()`; verificación final automática). Segunda tanda tras re-ver el Excel: SACTRACK ×4, SACTRAK ×2, SACTRACH/SALTRCK/SALTTRAKC ×1 → **+9 vehículos** (respaldo `vehEmpresaSat_20261215_092635.json`); SATRACK queda en 926.
- Respaldo reversible en `scripts/backups/vehEmpresaSat_20261215_092203.json` ({placa: valor_anterior} × 415).
- Las demás empresas (SIMÓN ×42, DETEKTOR ×12, GEOTAB, RASTRACK, etc.) quedaron intactas por diseño. Hallazgo al margen: el campo también contiene URLs, teléfonos, "NO", "FAW 360"… — suciedad que no se tocó en esta pasada.
- Los nuevos SATRACK ya salen unificados en el Excel detallado (columnas satelitales de hoy).

---

## [2026-12-15] - Excel detallado de vehículos: columnas satelitales

- **`GET /vehiculos/exportar-excel`** (`integrappi/rutas/vehiculos.py`): 3 columnas nuevas en la sección del vehículo, tras «Vence SOAT» — **Empresa satelital, Usuario satelital, Clave satelital** (`vehEmpresaSat`/`vehUsuarioSat`/`vehClaveSat`). Decisión del usuario a pesar de la advertencia: es una credencial de monitoreo que viaja en el adjunto — mismo trato de PII por diseño que las cédulas completas (documento interno de Seguridad); distribución bajo responsabilidad de quien lo descarga.
- Test: `test_exportar_excel` de `tests/test_estudios_automaticos.py` afirma las columnas y el contenido.
- Deploy: SOLO backend.

---

## [2026-12-11] - Fortalecimiento de seguridad: JWT en CRUD, reset robusto y routers operativos con token

### 🔐 Contexto — auditoría de seguridad
Auditoría defensiva del backend y frontend: los módulos `fin_*` y `seguridad_estudios` estaban bien protegidos (JWT + RBAC), pero el resto de la API operativa autenticaba por **afirmación del cliente** (el parámetro `usuario=` que enviaba el frontend). Tres rondas de remediación (todas en el MISMO deploy):

### Ronda 1 — CRUD de usuarios y recuperación de contraseña
- **CRUD `baseusuarios` con ADMIN**: nueva dependencia `_requiere_admin_baseusuarios` (JWT + perfil ADMIN) en los 13 endpoints administrativos (crear/editar/eliminar/listar/perfil/activo/clientes/…). **Cierra la auto-elevación a ADMIN**: antes `POST /baseusuarios/` era público y aceptaba perfil ADMIN. Quedan públicos a propósito: `/perfiles-meta`, `/perfiles-disponibles`, `/despachadores` (los usa TablaPedidos), logins, token y recuperación.
- **Reset de contraseña rehecho** (modelo de `seguridad_estudios`): código de **6 dígitos con `secrets`** (antes 4 con `random`), guardado **solo como hash bcrypt** (`recovery_code_hash`), **expira 15 min**, **5 intentos** por código (`$inc` atómico por fallo) y **cooldown 60 s** de re-emisión. El campo legacy `recovery_code` en claro queda automáticamente inválido. Nueva clave: mínimo 6 caracteres. Los códigos legacy de 4 dígitos enviados antes del deploy dejan de validar (pedir uno nuevo).
- **FIX regex**: `loginseguridad` y `/recuperar/*` ahora escapan el correo con `re.escape` (enumeración/ReDoS).
- **`aut2.py`** (colección legacy `usuarios`, portal propietarios): `GET/PUT/DELETE /usuarios/{id}` solo la cuenta PROPIA (antes cualquier token cambiaba la clave de cualquier propietario); `bd/models/usuario.py` ya no devuelve el hash de la clave en las respuestas.

### Ronda 2 — cierre de superficies abiertas
- **`/tusdatos` completo detrás de ADMIN** (dependencia de router): muere el proxy passthrough con credenciales Basic de la empresa (`ANY /proxy/{ruta}`), la emisión de API tokens (`POST /token`) y las consultas pagadas sin control. Los helpers internos (`_bajar_*_pdf`) no pasan por HTTP — `estudios_automaticos` intacto.
- **`/debug/*`**: router ADMIN + `/ip` enmascara `usuario:clave@` del proxy + `/env` sin `value_preview` (revelaba valores cortos completos).
- **`/docs`, `/redoc`, `/openapi.json` desactivados en Render** (`RENDER=true`): reactivar con `HABILITAR_DOCS=1` en el dashboard. Local sin cambios.
- **`.dockerignore`**: entra `tok_tmp.txt` (JWT vivo), `respaldo_*.json` (PII), `tests/`, `TUSDATOS/`, `documentacion/`, `*.xlsx`; se **quitó la exclusión de `bd/`** (bomba: `main.py` importa `bd.bd_cliente`; sin el paquete la imagen no arranca).

### Ronda 3 — routers operativos con identidad desde JWT
- **Patrón ContextVar**: dependencia de ROUTER `_actor_desde_token` valida el Bearer y deja el actor en `_actor_oc`; `_resolver_usuario()` lee de ahí y **IGNORA el `usuario=` del cliente**. Fallback `_resolver_usuario_bd` solo para módulos aún no migrados (beacons de telemetría) y tests unitarios. Los cuerpos de los endpoints no se tocaron.
- **Migrados**: `otros_costos.py` (router completo ~25 endpoints), `cuentas_placa.py` (reusa la dependencia; datos bancarios), `indicadores_cliente.py` (su propio ContextVar; **`consulta-guia` era ANÓNIMO antes**), `telemetria.py` SOLO `/resumen` (el beacon `/evento` queda abierto: fire-and-forget, no puede mandar headers).
- **JWT de 20 min → 12 h** (`JWT_EXPIRE_MINUTES`, default 720): sin esto, exigir Bearer expulsaba a los operativos cada 20 min. La dependencia re-valida `activo` contra la BD en cada request.
- **Frontend**: helper central `Funciones/ApiPedidos/http.ts` (`authHeaders`/`conAuth`/`crearApiAuth` con interceptor 401→login). Aplicado a `usuarios.tsx` (CRUD GestionUsuarios), `otrosCostos.tsx` + `cuentasPlaca.tsx` (instancia axios), `DashboardCliente` (fetchAuth×8), `PanelMisClientes`, `UsoAppP`, `UsoPortalKP`. `OlvidoClaveBaseUsuario`: placeholder 6 dígitos y mínimo 6 caracteres alineado con el backend.

### 🧪 Tests
+20 nuevos (`test_tusdatos_guard.py`, `test_guard_routers_operativos.py` — incluida la prueba de que suplantar `usuario=ADMIN.X` con token de OPERATIVO devuelve perfil OPERATIVO —, suite de recuperación en `test_baseusuarios_auth.py`, guards en `test_padrino.py`); actualizados `test_telemetria_portal.py` y `test_monitor_ws.py` al flujo con token. **Suite: 1287 OK**. Build de Next.js OK.

### ⚠️ Deploy y pendientes
- **Deploy backend + frontend JUNTOS, obligatorio**: el backend nuevo rechaza sin Bearer los routers migrados; el frontend nuevo es inofensivo con backend viejo.
- Tras el deploy, sesiones de más de 12 h piden re-login una vez.
- **Rotación de secretos (manual, dashboard de cada proveedor)**: asumir comprometidos los del `.env` + clave GCS de `credenciales.json`. Para sacar esta última de la imagen: Render → Secret Files + `GOOGLE_APPLICATION_CREDENTIALS`, y entonces agregarla al `.dockerignore`.
- **Ronda 4 pendiente**: `vehiculos.py` (mixto Torre+conductores), `conductores.py` (login-como, alta-seguridad), `citas_entrega`/`novedades_ot`/`apariencia` (fallback legacy), `sync_v3`, firma `X-Hub-Signature-256` del webhook WA, biometría, `disparar` estudios.

---


## [2026-12-11] - FINANCIERO entra a la Torre de Control con menú restringido

### ✨ Cambio
El perfil FINANCIERO aterriza tras el login en `/Modulos` (antes: pantalla de elección `/EleccionFinanciero`, ahora sin uso) y ve el mismo menú lateral que los perfiles multi-módulo, pero **restringido**: solo los grupos OTROS COSTOS y FINANZAS (más INDICADORES si tiene el perfil adicional VISUALIZADOR), sin ítems directos externos (RNDC, Vulcano, TMS…). También ve la pestaña lanzadora MÓDULOS en el resto de páginas. **Motivo**: darle admin en `fin.usuarios` no cambiaba el aterrizaje — el routing lo gobierna el perfil de `baseusuarios`, no el rol del módulo fin.

### 🔧 Archivos
- `Funciones/hogarPorPerfil.ts`: FINANCIERO fuera de `HOGAR_POR_PERFIL` (hogar `/Modulos`; deja de ser micro-portal).
- `Funciones/menuModulos.ts`: `construirMenu()` restringe los grupos del FINANCIERO; `ind_mis` también visible para el perfil adicional VISUALIZADOR.
- `Paginas/LoginUsuarios/index.tsx`: aterrizaje FINANCIERO → `/Modulos`; conserva `clientePedidosCookie=MEDICAL_CARE` (necesaria para Estado de Vehículos).
- `Paginas/EleccionFinancieroP/index.tsx`: redirige siempre al hub (conservada por rollback).
- `OtrosCostosP` / `HistoricoOtrosCostosP`: enlace «⬅ Inicio» del FINANCIERO → `/Modulos`.

⚠️ Deploy **solo frontend**. Decisión deliberada: NO se le abrió el grupo PROGRAMACIÓN (expondría ítems del portal Medical Care cuyos guards solo miran la cookie de portal). El backend no cambió — los permisos fin se siguen revalidando contra `fin.usuarios` en cada request.

---

## [2026-12-07] - Financiero: tabla de artículos invisible y plantilla de cargue sin token

### 🐛 Problema 1 — «Nueva requisición» sin campo de Artículos o servicios
En pantallas donde el formulario excede el `max-height: 88vh` del modal, la tabla de líneas colapsaba a **0 px** (solo quedaba su borde como una línea tenue): `.fin-modalCuerpo` es columna flex con scroll interno y `.fin-tablaWrap` tiene `overflow: auto` — en flexbox eso baja su altura mínima a 0, así que absorbía toda la compresión mientras los grids de campos (overflow visible) conservaban su piso. Mismo bug latente en todos los modales con tabla (Traslados, Viajes, Cajas…).

### ✨ Fix
`Paginas/FinancieroP/estilos.css`: `.fin-tablaWrap { flex-shrink: 0; }` — la tabla conserva su altura y scrollea el cuerpo del modal.

### 🐛 Problema 2 — «Descargar plantilla» abría un JSON de error
El enlace hacía `window.open` directo al backend: una navegación de navegador **no envía el header `Authorization: Bearer`** (el token fin vive en localStorage) → `GET /fin/requisiciones/formato-cargue` respondía 401. Era la misma trampa que la capa API ya documentaba para los ZIP («fetch+blob porque el `<a>` no lleva Authorization»); este enlace se le había escapado.

### ✨ Fix
- `Funciones/ApiPedidos/financiero.ts`: nueva `descargarFormatoCargue()` con el patrón de `descargarZipSoportes` (fetch con Bearer → blob → `<a download>` → revoke).
- `pestanas/requisiciones/ModalReqForm.tsx`: el enlace llama a esa función (con toast si falla). El endpoint sigue protegido — no se tocó el backend.

⚠️ Deploy **solo frontend** (ambos fixes juntos, sin dependencia del backend).

---

## [2026-12-04] - Fix: 8 tests de fin fallaban por contaminación de sesión en pytest

### 🐛 Problema
`tests/fin/test_admin.py::TestUsuarios` (5) y `tests/fin/test_permisos_finos.py::TestOverridesPorUsuario` (3) fallaban **solo al correr tras el resto de la suite** (en aislamiento pasaban). Otros módulos de test parchean `bd.bd_cliente` con un `MagicMock` **a nivel de módulo** y esa contaminación persiste en toda la sesión de pytest: al llegar los tests de fin, `_nombre_desde_baseusuarios()` recibía de `find_one()` un mock truthy cuyo `.get("nombre").strip()` era OTRO mock, que se colaba hasta el INSERT/UPDATE de `fin.usuarios` (`sqlite3.ProgrammingError: type 'MagicMock' is not supported`).

### ✨ Solución — defensiva en producción (no en los tests)
- `rutas/fin_usuarios.py` `_nombre_desde_baseusuarios()`: además de excepciones, filtra respuestas que no sean `dict` → `None` → el llamador usa su fallback (`req.nombre` o el correo).
- `/fin/usuarios/candidatos`: el loop del cursor salta documentos que no sean `dict` (mismo vector: con el mock envenenado el `for` reventaba fuera del `try`).

### 🔧 Archivos
- `rutas/fin_usuarios.py` (2 guards de `isinstance`). Suite: **1248 OK, 0 fallos** (antes 1239+8).

⚠️ Deploy **backend** (puede ir junto con el blindaje OOM del 2026-12-02, ambos pendientes). La causa raíz —patches de módulo que sangran entre tests— sigue ahí; si algún día otra ruta lee Mongo en un test de fin, habrá que blindarla igual o migrar esos parches a fixtures.

---

## [2026-12-02] - Blindaje OOM tras la caída del 1-dic (Render, 2 GB)

### 🐛 Contexto — caída del servicio mar 1-dic ~17:21
El proceso superó el límite de 2 GB y el kernel lo mató (OOM kill: el log se corta sin traceback, en plena descarga de la planilla 1052591). Diagnóstico con métricas de Render: **espiga vertical de ~55% a 100%**, no rampa — pico de concurrencia, no fuga. Coincidieron: arranque del Chromium del bot Siscore (400–700 MB instantáneos) + `/pedidos/cargar-masivo` (pandas duplicando el DataFrame completo) + 3–4 consultas de planillas apiladas esperando el lock hasta 300 s cada una, sobre un baseline ya alto (~1,1 GB).

### ✨ Cupo de consultas para el bot Siscore (429 en vez de cola infinita)
- `Funciones/bot_siscore.py`: `BotSessionManager` gana un semáforo `SISCORE_BOT_SOLICITUDES_SIMULTANEAS` (default 3 = 1 en ejecución + 2 en cola). Por encima, `consultar()` lanza `BotOcupadoError` inmediatamente.
- `rutas/siscore_consultas.py`: `/siscore/consultar-planillas-bot` lo traduce a **429** con mensaje humano («El bot de Siscore está ocupado…»). Antes los requests se apilaban en el threadpool esperando el lock del navegador.

### ✨ Instrumentación de memoria (la próxima caída queda explicada en el log)
- Módulo nuevo `Funciones/mem_info.py` (`mem_info()`: VmRSS/VmPeak de /proc, fallback getrusage); `rutas/banco.py` delega en él su `_mem_info`.
- El tick de `sync_v3` (`main.py`, cada 30 s) ahora imprime `RSS=… MB, pico=… MB`.
- `bot_siscore`: RSS al crear sesión y al cerrar recursos; contador de **páginas abiertas** tras cada consulta (detector de fugas de popups: si crece consulta a consulta, hay fuga de pestañas).

### ✨ Cierre forzado de Chromium (red anti-zombis)
- `_cerrar_recursos` se tragaba las excepciones del `close()`: un fallo dejaba el navegador vivo filtrando cientos de MB (vector de fuga por re-login cada TTL de 15 min). Ahora `_pids_chromium_hijos()`/`_matar_chromium_huerfanos()` (escaneo de /proc, hijos directos) aplican SIGKILL a lo que sobreviva. No-op en Windows.

### 🔧 cargar-masivo sin duplicar el DataFrame
- `rutas/pedidos.py`: la normalización pasa de `df.fillna("").astype(str).applymap(str.strip)` (3 copias completas del frame en RAM + FutureWarning) a conversión **columna a columna** (`fillna("").astype(str).str.strip()`).

### 🔧 Archivos
- `Funciones/mem_info.py` (nuevo), `Funciones/bot_siscore.py`, `rutas/banco.py`, `rutas/siscore_consultas.py`, `rutas/pedidos.py`, `main.py`
- Suite: 1239 OK; 8 fallos **preexistentes** en `tests/fin/` (MagicMock filtrándose al INSERT de `fin.usuarios`, ajenos a este cambio).

⚠️ Deploy **backend**. El 429 del bot es nuevo: el frontend mostrará el mensaje como error de consulta — si algún flujo consulta en ráfaga habrá que reintentar. Los logs ganan `RSS=…` cada 30 s (ruido esperado).

---


## [2026-11-30] - Paginación en bandeja Aprobados de /revision + reenvío del link de autorización cuando faltan declaraciones (Declaración 8)

### 🐛 Paginación REAL en `/revision?bandeja=aprobados`
- **Problema**: la bandeja Aprobados no tenía paginación y solo mostraba los 10 vehículos más recientes. El endpoint `GET /vehiculos/obtener-aprobados-paginados` solo aceptaba `search`+`limit` (sin salto de página) y la paginación de la UI estaba hardcodeada solo para la bandeja «En revisión» (`totalPages = pestanaActiva === "revision" ? … : 1`).
- **Backend** (`integrappi/rutas/vehiculos.py`): el endpoint acepta `page` (1-based) y aplica `skip = (page-1) * limit`. El `total` que ya devolvía no cambia.
- **Frontend** (`integrapp-next/src/Paginas/revision/index.tsx`): `fetchAprobados(busquedaConfirmada, currentPage)` — cambia de página re-consultando al servidor (`currentPage` en las deps del efecto de Aprobados); `limit: vehiclesPerPage` (20, antes viajaba 10); `totalPages` de Aprobados calculado con el `total` real del backend; `paginaActual` sin slice local (la página ya viene recortada). El reset a página 1 al cambiar de bandeja/búsqueda ya existía.

### ✨ Reenvío del link de autorización (habeas data) cuando FALTAN declaraciones exigidas
- **Problema**: quien aceptó la política de 7 declaraciones (anterior al 2026-11-18) queda con la «Declaración 8 — Acuerdo de Nivel de Servicio» en rojo «falta» y NO había forma de enviarle el link de nuevo: la autorización era un evento de una sola vez — `_sujeto_ya_autorizado` bloqueaba siempre (incluso con `forzar:true`) y `TarjetaHabeasData` solo pintaba el bloque de envío cuando la evidencia estaba VACÍA.
- **Solución**: re-consentimiento **COMPLETO** (no parcial) — la persona acepta las 8 declaraciones de la versión vigente (lo que `/autorizacion/aceptar` ya exige); la evidencia append-only registra las entradas nuevas con `version: 8` y las de la v7 quedan como histórico.
- **Backend** (`integrappi/rutas/conductores.py`): nuevo helper `_faltan_declaraciones_exigidas(cedula)` (tiene aceptaciones PERO falta alguna exigida de la política vigente; una aceptación sin `declaracion_id` = política completa legado y cubre todas) + predicado `_autorizacion_por_completar` (best-effort: un fallo lo trata como completo para no re-enviar de más). El guard de `_solicitar_autorizacion` cede en ese caso y la respuesta gana `completar_declaraciones: true`. Mismo criterio en `POST /autorizacion/reenviar-pendientes` (por placa), `enviar_autorizaciones_pendientes` (envío automático al pasar a revisión) y `_disparar_habeas_conductor2`. El autorizado COMPLETO sigue sin envío.
- **Frontend** (`integrapp-next/src/Paginas/revision/componentes/TarjetaHabeasData.tsx`): el bloque de envío/firma en papel se pinta también cuando `faltantesDe(p).length > 0` (botón **«Completar declaraciones»**); chip ámbar «Falta N declaraciones — reenviar link» en vez del verde «Autorización registrada»; el correo se prellena con el de la persona (cuenta/evidencia) si la ficha del vehículo no lo tiene.

### 🔧 Archivos
- Backend: `rutas/vehiculos.py`, `rutas/conductores.py`, `tests/test_autorizacion_sujetos.py` (+2: `test_autorizado_con_declaracion_faltante_si_envia`, `test_autorizado_completo_no_envia`)
- Frontend: `Paginas/revision/index.tsx`, `Paginas/revision/componentes/TarjetaHabeasData.tsx`

⚠️ Deploy **backend + frontend JUNTOS** (ambos fixes tocan ambos lados). Los afectados por la Declaración 8 no reciben nada automático hasta la próxima re-revisión de su placa o el botón ✈️ «Reenviar» por placa / «Completar declaraciones» manual.

---

## [2026-11-30] - Segundo perfil adicional VISUALIZADOR (por-USUARIO) + fix toggle de adicionales

### ✨ Un usuario puede tener perfil principal + VISUALIZADOR adicional
- **Necesidad**: varias personas tienen el perfil FINANCIERO pero solo UNA debía ver también los dashboards de «Mis Indicadores». Se resolvió por-USUARIO con el mecanismo de perfiles adicionales (patrón PADRINO, 2026-10-15), no ampliando el perfil.
- **Backend** (`integrappi/rutas/baseusuarios.py`): `PERFILES_ADICIONALES_VALIDOS = {PADRINO, VISUALIZADOR}`; nuevo mapa `ADICIONALES_REDUNDANTES_CON` (VISUALIZADOR es redundante para ADMIN y VISUALIZADOR principal; PADRINO lo sigue siendo para SEGURIDAD/ADMIN/PADRINO). `PATCH /{id}/perfiles-adicionales` es la fuente de verdad: nunca persiste un adicional inválido o redundante.
- **Backend** (`integrappi/rutas/indicadores_cliente.py`): `GET /mis-indicadores` acepta `'VISUALIZADOR' ∈ perfiles_adicionales` del usuario resuelto en `baseusuarios` — entra como solo lectura con TODOS los dashboards publicados, sin asignación `clientes_siscore`.
- **Frontend GestionUsuarios**: checkbox **«+ Visualizador»** en la tabla y en el formulario de creación (junto al de «+ Padrino»).
- **Frontend accesos**: guard de `PanelMisClientes` acepta el adicional (cookie `usuarioInfoPedidosCookie`); tarjeta «Indicadores» en `/EleccionFinanciero` SOLO para quien lo tiene; tarjeta «Mis Indicadores» del hub `/indicadores` también para el adicional; paridad del Monitor en `DashboardCliente`.
- **Frontend históricos** (pedido del mismo día): las tarjetas de solo lectura del hub (`PedidosCompletados`, `Histórico de Pedidos`, `Histórico Otros Costos`) también aparecen con el adicional. `HistoricoPedidosP` recibe al usuario como `perfilEfectivo='VISUALIZADOR'` (solo lectura + export); `PedidosCompletados` no tiene guard de perfil; `HistoricoOtrosCostos` ya permitía FINANCIERO de por sí (conserva su alcance por clientes aprobados).
- **Fix latente**: los toggles de adicionales en GestionUsuarios enviaban `[]` al desmarcar y **borraban cualquier otro adicional** — ahora preservan la lista completa.

### 🔧 Archivos
- Backend: `rutas/baseusuarios.py`, `rutas/indicadores_cliente.py`, `tests/test_padrino.py` (+4 tests de normalización)
- Frontend: `Paginas/GestionUsuariosP`, `Paginas/IndicadoresMisClientes/PanelMisClientes`, `Paginas/EleccionFinancieroP`, `app/indicadores/page.tsx`, `Paginas/IndicadoresClientes/DashboardCliente`, `Paginas/HistoricoPedidosP`

⚠️ Deploy **backend PRIMERO**. El usuario marcado debe cerrar/abrir sesión una vez para que la cookie `usuarioInfoPedidosCookie` traiga el adicional. Los demás FINANCIERO no cambian en nada.

---

## [2026-11-23] - Auditoría de tarifarios: CONTROL edita /Tarifas y /GestionTarifasRutas + historial de cambios

### ✨ Perfil CONTROL en ambos tarifarios
- `/GestionTarifasRutas` pasa de solo ADMIN a **ADMIN + CONTROL** (guard de `GestionTarifasRutasP`; el nav de Medical Care ya mostraba el ítem a CONTROL).
- `/Tarifas` queda **solo lectura** para perfiles ≠ ADMIN/CONTROL (sin botones de Nueva tarifa/Editar/Eliminar/Cargar Archivo; Exportar sigue para todos). El ítem «Tarifas» del menú de usuario de Pedidos y PedidosCompletados pasa de solo ADMIN a ADMIN+CONTROL.

### ✨ Colección nueva `historial_tarifas` (auditoría: quién/cuándo/qué)
- Un documento por evento: `{accion (creacion|edicion|eliminacion|carga_masiva), tarifario (fletes|fletes_rutas_fmc), registro ("ORIGEN → DESTINO" / "CC → RUTA"), registro_id, usuario, nombre_usuario, rol, fecha UTC, campos_modificados [{campo, valor_anterior, valor_nuevo}], snapshot (eliminaciones: doc completo), resumen (carga masiva: insertados/errores/borrados + snapshot_borrados en fletes, cuyo masivo REEMPLAZA TODO), ip}`. Sobrevive a eliminaciones de tarifas.
- Módulo nuevo `integrappi/rutas/historial_tarifas.py`: helpers `_resolver_usuario`/`_requiere` (patrón otros_costos — perfil REAL de baseusuarios, el backend no confía en el frontend), `_diff_campos` (ignora `_id`), `_registrar_evento` (nunca rompe el flujo de negocio).
- Escrituras de `/fletes` y `/fletes-rutas-fmc` (POST/PUT/DELETE/cargar-masivo): `usuario` **obligatorio** (Query en REST, Form en masivos) + guard `PERFILES_EDICION_TARIFAS = {ADMIN, CONTROL}`. Los GET no cambian (Pedidos lee `tarifas` directo por Mongo). `/fletes/cargar-otros-costos` no se toca.
- Nuevo router **`GET /historial-tarifas/`**: `usuario` (obligatorio), `tarifario`, `registro` (historial de UNA tarifa), `accion`, `incluir_masivas` (requiere tarifario), `limite` (máx 2000) — eventos más reciente primero, solo ADMIN/CONTROL.

### ✨ UI de historial
- Botón **«Historial»** en ambas páginas (ADMIN/CONTROL) → `Componentes/ModalHistorialTarifas`: fecha (hora Colombia), usuario+rol, acción con color, diffs antes→después, snapshot expandible de eliminaciones, filtro por tarifario y **export a Excel**. Es el único lugar donde se ven eliminaciones y cargas masivas.
- **«Historial de esta tarifa» dentro del modal de edición** de ambos tarifarios (`HistorialPorRegistro`): línea de tiempo de lo que ha sufrido esa tarifa; en `/Tarifas` incluye las cargas masivas (reemplazan todo el tarifario); en GTR se ancla a los valores originales (`modalEditar`).
- API clients `fletes.tsx`/`tarifasRutasFmc.tsx` envían `usuario` (cookie `usuarioPedidosCookie`) en toda escritura; nuevo `historialTarifas.tsx`.

### 🔧 Archivos modificados
- `integrappi/rutas/historial_tarifas.py` (nuevo), `rutas/fletes.py`, `rutas/tarifas_rutas_fmc.py`, `main.py`
- `integrappi/tests/test_historial_tarifas.py` (nuevo, 26 tests)
- `integrapp-next/src/Componentes/ModalHistorialTarifas/` (nuevo), `src/Funciones/ApiPedidos/historialTarifas.tsx` (nuevo), `fletes.tsx`, `tarifasRutasFmc.tsx`
- `integrapp-next/src/Paginas/TarifasP/index.tsx`, `src/Paginas/GestionTarifasRutasP/index.tsx`, `src/Paginas/Pedidos/index.tsx`, `src/Paginas/PedidosCompletados/index.tsx`

⚠️ Deploy **backend PRIMERO**, luego frontend (si el frontend nuevo llega antes, toda escritura de tarifas falla con 422 por falta de `usuario`).

---

## [2026-10-06] - Excel de Otros Costos: fechas dd/mm/aaaa sin hora

### ✨ Fechas del Excel de Otros Costos sin hora (backend)
- El Excel de /OtrosCostos (`POST /otros-costos/exportar-excel`, `integrappi/rutas/otros_costos.py`) mostraba las fechas como ISO completo con hora (`2026-10-05T21:30:00`). Ahora las columnas **Fecha Creación**, **Fecha Aprobación** y **Fecha Pago** salen como **dd/mm/aaaa**.
- Nuevo helper `_fecha_ddmmyyyy()`: convierte la fecha UTC (naive) de Mongo a zona Colombia (−5 h) antes de formatear, y también acepta strings ISO (con o sin `Z`). `_fecha_a_str()` queda intacto para el resto de usos (serialización API/UI).
- PENDIENTE deploy en Render.

## [2026-09-26] - % Uso del vehículo en 4 páginas, filtro y orden por columna, regionales de la operación y fix de zona horaria

### ✨ Columna «% Uso» del vehículo solicitado (Pedidos, PedidosCompletados, SolicitudVehiculos, HistoricoPedidos)
- `% uso = kg reales ÷ tope del tipo solicitado × 100`, con los mismos topes del tablero de costo-operación (`TOPES_TIPO_VEH`: CARRY 1.000 … TRACTOMULA 34.000). Tipo = `tipo_vehiculo_sicetac` con respaldo `tipo_vehiculo` (split por `_`); sin tope conocido → `—` gris.
- Se pinta como **badge con FONDO de color y letra blanca** (rango de los gráficos): rojo `#e34948` < 80%, verde `#1baf7a` ≥ 80%.
- Helper compartido `integrapp-next/src/Funciones/usoVehiculoSolicitado.ts` (`usoVehiculoSolicitado`, `colorUsoVehiculo`, `badgeUsoVehiculo`, `cumpleFiltroUsoVehiculo`), espejo de `TOPES_TIPO_VEH`/`_tipo_solicitado` del backend.
- Posición: a la izquierda de Estado(s) en Pedidos, SolicitudVehiculos (tabla de resultados) e HistoricoPedidos; en PedidosCompletados quedó antes de «Flete Solicitado». La tabla de solicitudes pendientes (sin columna Estado) la lleva tras «Tipo Vehículo». También en el modal de detalle del Histórico. Ajuste de `colSpan` en las filas de detalle expandibles.

### ✨ Filtro por % Uso (HistoricoPedidos y PedidosCompletados)
- Select «% Uso»: todos / menor a 30% / menor a 80% / 80% o más (`cumpleFiltroUsoVehiculo`; sin tipo evaluable queda fuera de los rangos).
- Se aplica en `cargarHistorico`/`fetchData` (lado cliente) para que SOLO tome efecto al presionar Buscar/Filtrar. Incluye el modal móvil de filtros de Completados.

### ✨ Orden por columna estilo Excel (PedidosCompletados y HistoricoPedidos)
- Clic en el título: asc → desc → orden original. Flecha ▲/▼ solo en la columna activa.
- Números por valor, texto con collation `es` numérico ("G9" < "G10"), nulos SIEMPRE al final. Respeta el filtro de % uso y el buscador (ordena lo visible).
- Comparador compartido `src/Funciones/ordenTabla.ts`; helpers `valorOrden`/`thOrden` por página.

### ✨ Regionales de la operación (corrección del filtro regional)
- La regional vive DENTRO del consecutivo del vehículo: `CELTA-20260924-M-2026924-ANTIOQUIA-2` → **ANTIOQUIA**. Las 15 regionales: ANTIOQUIA, BOGOTA CENTRO ALTO/BAJO/NORTE ALTO, CENTRO 1-4, COSTA NORTE 1-3, EJE CAFETERO, OCCIDENTE, SANTANDER, SUR.
- El filtro de /Pedidos y /PedidosCompletados usa ESA lista y filtra **en cliente** (`src/Funciones/regionalVehiculo.ts` → `regionalDeVehiculo`): el campo `regional` de los documentos es la bodega (CELTA, FUNZA…), no esta regional. Alcance por perfil sin cambios (restringidos siguen limitados por backend).
- Nota: el Excel de Completados ya no respeta la regional del select (el backend no puede filtrar por ese token).

### ✨ Excel de Completados e Histórico con % Uso y Regional (backend)
- **% Uso** en los 4 export: `/exportar-completados` («% Uso (vehículo)»), detallado hoja Vehículos («% Uso» tras Kg Sicetac) y hoja Pedidos («% Uso (vehículo)»), e histórico (`% Uso` tras «Vehículo SICETAC», con semáforo de fuente). Hoja «Detalle por Pedido» del histórico SIN la columna (fila por pedido Vulcano, no aplica).
- El valor se guarda como **decimal** (0,794) con formato Excel `0,0%` (se lee 79,4% pero opera en fórmulas); celda vacía si no hay tope.
- **Regional** extraída del consecutivo (`_regional_de_vehiculo` en `pedidos.py`, fallback al campo `regional`); el export simple no tenía columna Regional y se agregó tras «Vehículo».

### 🐛 Fix — Zona horaria Colombia en PedidosCompletados
- Frontend: `today` ahora sale de `Intl.DateTimeFormat('en-CA', { timeZone: 'America/Bogota' })` — antes `toISOString()` (UTC) y después de las 7 p. m. el filtro amanecía al día siguiente.
- Backend: `_filtro_fecha_colombia()` en `pedidos.py` aplica el rango `05:00 UTC → 05:00 UTC del día siguiente` en listar/exportar/exportar-detallado — antes `00:00–23:59` UTC y lo tramitado tras las 7 p. m. quedaba en el día siguiente del filtro (mismo criterio que ya usaba el histórico). La columna «Fecha» de los Excel resta 5 h.
- Consecuencia: datos vespertinos cambian al día correcto de Colombia en filtros y Excel.

### 🔧 Detalles menores
- Kg Reales / Kg Sicetac de PedidosCompletados ahora con separador de miles (`15.000`, alineados a la derecha); el orden por columna sigue usando el valor numérico.

### 🔧 Archivos modificados
- `integrapp-next/src/Funciones/usoVehiculoSolicitado.ts` (nuevo), `ordenTabla.ts` (nuevo), `regionalVehiculo.ts` (nuevo)
- `integrapp-next/src/Componentes/PedidosComponentes/TablaPedidos.tsx` — % Uso, regionales de la operación
- `integrapp-next/src/Componentes/PedidosComponentes/TablaPedidosCompletados.tsx` — % Uso, filtro uso, orden por columna, regionales, kg con miles, today Colombia
- `integrapp-next/src/app/SolicitudVehiculos/page.tsx` — % Uso (2 tablas)
- `integrapp-next/src/Paginas/HistoricoPedidosP/index.tsx` — % Uso (+modal), filtro uso, orden por columna
- `integrappi/rutas/pedidos.py` — `_uso_vehiculo_pct`, `_regional_de_vehiculo`, `_filtro_fecha_colombia`, columnas en los 3 export
- `integrappi/rutas/siscore_consultas.py` — % Uso en `/historico/exportar-excel`

---

## [2026-08-04] - Otros Costos: regional, causales en colección, formulario simplificado y tope $5M; fix OOM en Banco

### 🐛 Fix — Caída del servidor (OOM) al procesar extractos bancarios
El servicio en Render se caía (OOM kill silencioso, sin log) al tramitar PDFs grandes de extractos bancarios en `POST /banco/pdf-a-excel` (plan starter = 512 MB compartidos con Chromium). El endpoint era `async def` con trabajo síncrono pesado (pdfplumber + openpyxl), lo que además bloqueaba el event loop y atascaba los webhooks de WhatsApp.
- **`rutas/banco.py`**: el parseo del PDF y la generación del Excel ahora corren en un hilo (`asyncio.to_thread`); los estilos de openpyxl (`Font`/`Alignment`/`PatternFill`) se reutilizan en vez de crearse por celda; nueva función `_mem_info()` que registra RSS/pico de memoria en 3 puntos del request para diagnosticar futuros OOM.

### ✨ Otros Costos — Filtrado por regional (alineado con SolicitudVehiculos)
- **OPERATIVO** ahora ve **todas** las solicitudes (activas e históricas) de su regional (antes solo las que él creó). **ADMIN/ANALISTA/COORDINADOR/CONTROL** ven todo y tienen un **dropdown opcional** de regional. **FINANCIERO** sin cambios.
- Backend: helpers `_normalizar_regional`/`_aplicar_filtro_regional`/`_doc_coincide_regional` que normalizan los 3 formatos (código CO `CO05`, ciudad `CALI`, bodega `YUMBO`) y filtran por `$or` sobre `regional_registro` + `datos_servicio.centro_distribucion`. `_scope_lectura` aplica la regional del OPERATIVO (fallback a propias si no tiene); el parámetro `regional` del dropdown sólo se aplica a perfiles globales (anti-bypass). Detalle: OPERATIVO ve cualquier solicitud de su regional; **editar** sigue restringido al creador.

### ✨ Otros Costos — Causales/tipos de costo en colección (`causales_otros_costos`)
- `GET /otros-costos/tipos-costo` ahora lee de la colección `causales_otros_costos` con **auto-siembra** la primera vez (mismo patrón que `clientes_otros_costos`); editable directamente en Mongo. Lista por defecto: AFORO, CARGUE, DESCARGUE, DESVIO, DEVOLUCIONES, ENTREGA EN VEREDA, OTROS, PUNTO ADICIONAL, RECOLECCIONES, REQUERIMIENTO, STAND BY, TRASBORDO, TRASLADO, URGENCIA.

### 🔧 Otros Costos — Simplificación del formulario «Nueva solicitud»
- **Eliminado el campo «Concepto»**: cada costo queda con `tipo_costo`, `descripcion` y `valor` (la descripción ya cumplía esa función). Quitado del modelo `CostoConcepto`, la validación, el input y las tablas de detalle (activos e histórico). Los datos viejos con `concepto` quedan inertes en Mongo.
- **Eliminado el campo «Observaciones»** del formulario de creación/edición (todos los perfiles). Quitado de `CrearOtroCostoRequest`/`EditarOtroCostoRequest` y del frontend. Las solicitudes viejas que ya tienen observaciones las siguen mostrando en el detalle. **No** se tocó `observaciones` del pago (la nota de FINANCIERO).

### 🐛 Fix — Tope de $5.000.000 al valor total de la solicitud
El campo «Valor» permitía cifras absurdas. Ahora el total no puede superar **$5.000.000** (constante `LIMITE_VALOR_SOLICITUD`): el input limita la entrada y `validarForm` bloquea con *"El valor total ($X) supera el máximo permitido ($5.000.000)"*; el backend valida lo mismo en `_validar_solicitud` (crear y editar).

### 🔧 Archivos modificados
- `integrappi/rutas/banco.py` — fix OOM + `_mem_info`
- `integrappi/rutas/otros_costos.py` — regional, causales en colección, eliminar Concepto/Observaciones, tope $5M
- `integrapp-next/src/Funciones/ApiPedidos/otrosCostos.tsx` — `regional` en filtros; tipo `CostoConcepto` sin `concepto`
- `integrapp-next/src/Paginas/OtrosCostosP/index.tsx` — dropdown regional, eliminar Concepto/Observaciones, tope $5M
- `integrapp-next/src/Paginas/HistoricoOtrosCostosP/index.tsx` — dropdown regional, eliminar columna Concepto

---

## [2026-06-01] - HistoricoPedidos: campo Diferencia, tabla ampliada y fixes SolicitudVehiculos

### 🎯 Campo `diferencia` persistido en MongoDB
Se agregó el campo `diferencia = total_solicitado - tarifa_calculada` en todos los endpoints que escriben a las colecciones `pedidos_medical`, `pedidos_medical_historico` y `solicitud_veh_medical`:

- `POST /siscore/guardar-busqueda` — Calcula `diferencia` al crear planilla
- `POST /siscore/guardar-solicitud` — Calcula `diferencia` al crear solicitud
- `PUT /siscore/actualizar-solicitud` — Calcula `diferencia` al actualizar solicitud
- `PUT /siscore/actualizar-planilla-pedidos` — Calcula `diferencia` usando `tarifa_calculada` del documento existente

### ✨ HistoricoPedidos — Tabla ampliada a 26 columnas
La tabla pasó de 13 a 26 columnas, replicando las mismas columnas de SolicitudVehiculos. Columnas nuevas: **Estado** (badge colores), **Placa**, **Cant. Pedidos**, **Tipo Vehículo**, **Flete Solicitado** (tarifa_base), **Vehículo SICETAC**, **Descargue**, **Punto Adic.**, **Desvío**, **Aforo**, **Cant. Destinos**, **Código Pedido**, **Observaciones** (causal).

### ✨ HistoricoPedidos — Nuevo Excel con datos de MongoDB
- **Antes**: Exportaba formato transporte Siscore (REMESAS, MANIFIESTO, etc.) usando lista de planillas
- **Ahora**: Consulta directamente `pedidos_medical_historico` con los mismos filtros de la vista (fechas, perfil, regional, búsqueda)
- Filtra por regional automáticamente si el perfil es operativo
- Excel limpio con las 26 columnas, estilos por estado, formato monetario y auto-filtro

### 🐛 Fix — Display de recargos en SolicitudVehiculos
Se corrigió que las columnas Descargue, Punto Adicional y Desvío mostraban valores hardcodeados (`$50.000`, `$80.000`, `$100.000`) en vez del valor numérico real que el usuario digitó. Ahora muestran el valor dinámico con fallback a los valores por defecto solo para datos booleanos legacy.

### 🔧 Archivos modificados
- `integrappi/rutas/siscore_consultas.py`
  - Campo `diferencia` en 4 endpoints
  - Nuevo modelo `ExportarHistoricoExcelRequest`
  - Endpoint `/historico/exportar-excel` reescrito
- `integrapp-next/src/Paginas/HistoricoPedidosP/index.tsx`
  - Tabla ampliada de 13 a 26 columnas
  - Descarga Excel con filtros
  - Lee `diferencia` de MongoDB
- `integrapp-next/src/app/SolicitudVehiculos/page.tsx`
  - Fix display dinámico de recargos (3 columnas)
  - Fix cálculo de total_solicitado en solicitudes pendientes (2 lugares)

---

## [2026-05-07] - Gestión de Tarifas de Rutas FMC

### 🎯 Nuevo Módulo
- **Gestión de Tarifas de Rutas FMC** (`/GestionTarifasRutas`)
  - Acceso restringido a perfil ADMIN
  - CRUD completo para tarifas de rutas
  - Carga masiva desde archivos Excel
  - Descarga de plantilla Excel
  - Filtrado por Ruta y Centro de Costo
  - Validación de duplicados (centro_costo + ruta)

### ✨ Mejoras
- **MedicalCare**
  - Unificación de colores de botones a tono profesional (#005f56)
  - Layout vertical de botones para mejor usabilidad
  - Nuevo botón de acceso a Gestión de Tarifas

### 🔧 Backend
- Nuevo archivo: `integrappi/rutas/tarifas_rutas_fmc.py`
  - Endpoints CRUD para tarifas
  - Validación de duplicados con índice único
  - Carga masiva con validaciones
  - Generación de plantilla Excel

### 🎨 Frontend
- Nuevo componente: `GestionTarifasRutasP`
  - Tabla con todas las tarifas
  - Modales para crear/editar
  - Spinner animado de carga
  - Filtros combinados
- Nueva API: `tarifasRutasFmc.tsx`

### 📊 Base de Datos
- Nueva colección: `fletes_rutas_fmc`
  - Índice único en `centro_costo` + `ruta`

---

## [2026-04-XX] - Recuperación de Clave y Perfiles

### ✨ Nuevas Funcionalidades
- Recuperación de contraseña para baseusuarios
- Perfil CLIENTE_FMC (solo notificaciones)
- Notificaciones filtradas por tipo y CEDI

### 🔧 Archivos Modificados
- `integrappi/rutas/baseusuarios.py`
- `integrapp-next/src/Paginas/GestionUsuariosP/`

---

## Formato de Versionado

Este proyecto sigue el formato de versionado semántico: `MAJOR.MINOR.PATCH`

- **MAJOR**: Cambios incompatibles en la API
- **MINOR**: Nuevas funcionalidades compatibles
- **PATCH**: Correcciones de errores compatibles

---

## Convenciones de Commit

- `feat:` - Nuevas funcionalidades
- `fix:` - Correcciones de errores
- `docs:` - Cambios en documentación
- `style:` - Cambios de formato (espacios, etc.)
- `refactor:` - Refactorización de código
- `test:` - Adición de pruebas
- `chore:` - Cambios en procesos de construcción
