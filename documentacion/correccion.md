# Corrección de `hora_llegada` cuando Siscore arregle su reporte

> **Contexto (2026-12-18):** la columna `hora_llegada` de `informe_guias_tms`
> (« Hora  Llegada » del Informe General del TMS) la carga el **Bot 001** y la
> usa el OT para juzgar la **franja horaria** de las citas manuales de
> /CitasEntrega. El CAMPO de Siscore es el correcto, pero por un error de ellos
> el reporte traía una **hora diferente** durante los primeros días de carga.
> La tabla ya tiene esos valores malos. Este documento es el plan para
> corregirlos **cuando Siscore confirme el fix** — ejecutarlo solo en ese
> momento (pedírselo explícitamente a Claude/soportar cuando se sepa).

**Archivo relacionado:** `AGENTE IA/Bot 001/descargar_reporte_tms.py` (UPSERT
incondicional de `CAMPOS_ACTUALIZAR`) · Ver `INDICADORES.md` §«Cita con FRANJA
HORARIA en el OT».

---

## Principio clave (por qué NO se borra el campo)

El bot solo re-descarga guías que aparecen en un CSV: la corrida diaria trae las
de ayer y el refresco de pendientes solo las `estado NOT IN ('ENTREGADO')`
(ventana 90 días). Un `UPDATE ... SET hora_llegada = NULL` dejaría a las guías
**ya entregadas** con NULL para siempre (nunca vuelven a aparecer en un CSV) y
el OT perdería el dato en vez de corregirlo.

En cambio, el **UPSERT del bot sobrescribe `hora_llegada` incondicionalmente**
con lo que traiga el CSV (está en `CAMPOS_ACTUALIZAR`), entregadas incluidas.
Y el **OT no está pre-calculado**: se computa en cada consulta — en cuanto la
tabla quede corregida, dashboards, % OT, chips y Excel se corrigen solos (los
caches vencen en 5-10 min, no hay que limpiar nada).

**Regla: NO borrar. Re-correr el rango y el UPSERT pisa las horas malas.**

---

## Ejecución (cuando Siscore confirme el fix)

### Paso 0 — Preparación (sin deps de Siscore)

- [ ] Confirmar con Siscore que el reporte ya trae la hora correcta.
- [ ] Determinar el **rango afectado**: desde la primera corrida del bot que
      cargó `hora_llegada` (columna creada el **2026-12-18**) hasta la fecha
      del fix. Se puede afinar con:
      ```sql
      SELECT MIN(fecha_entrega), MAX(fecha_entrega), COUNT(*)
      FROM informe_guias_tms
      WHERE hora_llegada IS NOT NULL;
      ```
- [ ] Confirmar que el deploy del bot con la columna ya está en el repo
      `agentes` (copia local `AGENTE IA/Bot 001/` — push pendiente) y que la
      última versión corrió al menos una vez.

### Paso 1 — Verificar el dato nuevo ANTES de tocar nada

- [ ] Dejar correr el bot un día completo tras el fix (o descargar un CSV
      manual del TMS) y validar contra Siscore que la hora del informe es la
      correcta para 2-3 guías conocidas. **No continuar si el dato sigue malo.**

### Paso 2 — Backfill del rango afectado

Re-correr el bot en modo manual por rango (**trozos de ~15 días** — el TMS no
genera CSV de rangos largos a tiempo), desde el inicio del rango afectado hasta
la fecha del fix:

```bash
cd "AGENTE IA/Bot 001"
python descargar_reporte_tms.py 2026-12-18 2026-12-31
python descargar_reporte_tms.py 2026-01-01 2026-01-15   # ← ejemplo: continuar por trozos hasta cubrir el rango
# ...hasta la fecha del fix
```

- ⚠️ Cada trozo re-describe el rango completo (re-login por intento incluido);
  si un trozo falla 2 veces la corrida sale roja indicando el rango y la
  siguiente retoma desde ahí (comportamiento ya del bot).
- Las guías de esos días que sigan PENDIENTES también quedan cubiertas por el
  refresco automático posterior (90 días), no hace falta nada extra.

### Paso 3 — Verificación

- [ ] Conteo y muestra:
      ```sql
      SELECT guia, estado, fecha_entrega, hora_llegada
      FROM informe_guias_tms
      WHERE hora_llegada IS NOT NULL
      ORDER BY fecha_entrega DESC LIMIT 20;
      ```
- [ ] Cruzar 2-3 guías contra el TMS/Siscore (la misma consulta del reporte).
- [ ] En el portal (`/indicadores/mis-clientes/fresenius-kabi`): abrir el
      detalle de un día con guías «No cumplieron cita» y validar que la columna
      «Franja cita» + el chip ⏰ «Fuera de tiempo» cuadran con la hora real
      (el título del chip muestra la hora de llegada y la franja juzgada).
- [ ] Si algo no cuadra: NO re-ejecutar en loop; revisar el CSV artefacto de la
      corrida (GitHub Actions → artifacts) antes de repetir el trozo.

### Paso 4 — Cierre

- [ ] Anotar aquí la fecha del fix y el rango re-corrido:
      - Fix confirmado por Siscore el: ______
      - Rango backfill ejecutado: ______ → ______
      - Verificado por: ______
- [ ] (Opcional) Ajustar la nota de `INDICADORES.md` §Bot 001 si el hallazgo
      cambia algo del contrato de la columna.

---

## Blindaje TEMPORAL (solo si se decide antes del fix)

Si mientras Siscore corrige se quiere que el OT **no juzgue con horas viciadas**
(decisión del área; el impacto hoy es acotado a guías con cita manual + franja
entregadas el mismo día desde el 2026-12-18):

```sql
UPDATE informe_guias_tms SET hora_llegada = NULL;
```

El OT degrada a comparación solo por fecha (comportamiento diseñado para el
histórico). Es una red de seguridad **temporal**, NO un mecanismo de recarga:
tras el fix hay que ejecutar igualmente el backfill del Paso 2 — pero notar que
tras este UPDATE ya no se distinguirá qué filas tenían la hora mala, así que el
rango del Paso 0 pasa a ser «desde 2026-12-18 hasta el fix» completo.

---

## Qué NO hacer

- ❌ `UPDATE ... SET hora_llegada = NULL` como forma de "recargar" (las
  entregadas nunca se re-descargan solas: quedarían NULL para siempre).
- ❌ `ALTER TABLE ... DROP COLUMN` (rompería el SELECT del backend
  `guias_minimas_cliente`/`_COLUMNAS_PAGINA` → `/guias` responde 503).
- ❌ Re-correr rangos ANTES de confirmar el fix (sobrescribiría con la misma
  hora mala y gastaría corridas).
