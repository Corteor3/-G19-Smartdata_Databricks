# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Laboratorio · Clase 4 — Optimizaciones en Delta Lake
# MAGIC **Curso:** Ingeniería de Datos e IA con Databricks · **Datos:** ventas **sintéticas** creadas en este mismo notebook
# MAGIC
# MAGIC Una tabla Delta es una **carpeta** con archivos **Parquet** (los datos) y una subcarpeta **`_delta_log`** (el registro
# MAGIC de transacciones). Hoy cada comando que ejecutemos lo vamos a **ver en los archivos**: qué Parquet se crean, cuáles
# MAGIC quedan «huérfanos», cuáles se borran y qué anota el `_delta_log`.
# MAGIC
# MAGIC | Sección | Escenario | Qué miras en los archivos |
# MAGIC |---|---|---|
# MAGIC | 0 | Preparar el notebook | Schema, volumen y datos sintéticos |
# MAGIC | 1 | **Crear una tabla Delta y explorar su almacenamiento** | Un Parquet por escritura y un JSON por versión en `_delta_log` |
# MAGIC | 2 | **Particionar, insertar, `OPTIMIZE` y Z-order** | Carpetas `mes=9`, `mes=10`…; un Parquet nuevo por cada `INSERT`; compactación y orden |
# MAGIC | 3 | **`VACUUM`** | Los Parquet que ya no usa ninguna versión desaparecen del disco |
# MAGIC | 4 | **Time travel con `OPTIMIZE` y `VACUUM`** | Qué versiones se pueden leer y por qué |
# MAGIC | 5 | **`RESTORE`** | Restaurar no copia datos: vuelve a apuntar a Parquet que ya existen |
# MAGIC | 6 | **Liquid clustering** | Sin carpetas: los Parquet se ordenan por la clave de clustering |
# MAGIC | 7 | **Change Data Feed** | Aparece la carpeta `_change_data` |
# MAGIC | 8 | **`MERGE INTO`** | Parquet nuevos, *deletion vectors* y cambios en el CDF |
# MAGIC | 9 | Retos y limpieza | |
# MAGIC
# MAGIC **Antes de empezar**
# MAGIC 1. Pulsa **Connect** (arriba a la derecha) y elige **Serverless**.
# MAGIC 2. Ejecuta las celdas **en orden** con **Shift + Enter**. Cada sección usa lo que dejó la anterior.
# MAGIC 3. **No ejecutes dos veces** una celda que escribe datos (`INSERT`, `UPDATE`, `OPTIMIZE`…): crearía versiones extra y los
# MAGIC    números de versión de las secciones 4 y 5 ya no coincidirían. Si te pasa, vuelve a ejecutar desde la sección 0.
# MAGIC
# MAGIC **Cómo está hecho este notebook**
# MAGIC - El lenguaje predeterminado es **Python**, pero los ejemplos de Delta están en **SQL**: las celdas que empiezan con
# MAGIC   `%sql` se ejecutan como SQL. Python solo se usa para **listar archivos** (`dbutils.fs.ls`) y para mostrar **errores
# MAGIC   esperados** sin detener el notebook.
# MAGIC - Antes de cada celda hay una explicación y un bloque **Qué esperar** con el resultado que obtuvimos al probarlo.
# MAGIC   Los nombres de los archivos (`part-00000-…`) cambian en cada ejecución; las cantidades no.
# MAGIC
# MAGIC Fuentes oficiales: [What is Delta Lake?](https://learn.microsoft.com/azure/databricks/delta/) ·
# MAGIC [Table history](https://learn.microsoft.com/azure/databricks/delta/history) ·
# MAGIC [Partitions](https://learn.microsoft.com/azure/databricks/tables/partitions) ·
# MAGIC [OPTIMIZE](https://learn.microsoft.com/azure/databricks/delta/optimize) ·
# MAGIC [Data skipping y Z-order](https://learn.microsoft.com/azure/databricks/delta/data-skipping) ·
# MAGIC [VACUUM](https://learn.microsoft.com/azure/databricks/delta/vacuum) ·
# MAGIC [Liquid clustering](https://learn.microsoft.com/azure/databricks/delta/clustering) ·
# MAGIC [Change data feed](https://learn.microsoft.com/azure/databricks/delta/delta-change-data-feed) ·
# MAGIC [MERGE](https://learn.microsoft.com/azure/databricks/delta/merge) ·
# MAGIC [LIST](https://learn.microsoft.com/azure/databricks/sql/language-manual/sql-ref-syntax-aux-list).
# MAGIC Probado de principio a fin en Databricks Free Edition (serverless), noviembre 2026.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0 · Preparar el notebook
# MAGIC ### 0.1 · Schema y volumen
# MAGIC - Trabajamos en el catálogo **`workspace`**, que Free Edition crea por defecto. Si tu workspace no lo tiene, cambia
# MAGIC   `workspace` por un catálogo tuyo en **todo** el notebook (Edit → Find and replace).
# MAGIC - **`lab_delta`** es el schema de hoy y **`archivos`** un **volumen**: una carpeta gobernada por Unity Catalog donde
# MAGIC   puedes **ver y listar archivos**.
# MAGIC - **¿Por qué tablas «por ruta»?** En una tabla gestionada Databricks decide dónde guarda los archivos y **no te deja
# MAGIC   listarlos**. Por eso hoy guardamos las tablas Delta como **carpetas del volumen** y las usamos con la sintaxis
# MAGIC   ``delta.`/Volumes/…/carpeta` ``. Es la misma tabla Delta, solo que la ubicamos por su ruta y no por un nombre.
# MAGIC
# MAGIC **Qué esperar:** la celda termina sin resultado (`OK`).

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Schema y volumen del laboratorio (IF NOT EXISTS: no falla si ya existen)
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.lab_delta;
# MAGIC CREATE VOLUME IF NOT EXISTS workspace.lab_delta.archivos;

# COMMAND ----------

# MAGIC %md
# MAGIC ### 0.2 · Funciones de ayuda (Python)
# MAGIC Tres funciones pequeñas que usaremos en todas las secciones:
# MAGIC - **`ver_archivos(tabla, subcarpeta="")`**: recorre la carpeta de una tabla con **`dbutils.fs.ls`** (la utilidad de
# MAGIC   Databricks para listar archivos) y muestra cada archivo con su **tipo**, su **tamaño en KB** y su carpeta.
# MAGIC   Clasifica: `datos (Parquet)`, `log (JSON)`, `checksum (CRC)`, `checkpoint`, `deletion vector` y `change data (CDF)`.
# MAGIC - **`resumen_archivos(tabla)`**: compara los Parquet **que hay en disco** con los que **usa la versión actual**
# MAGIC   (`numFiles` de `DESCRIBE DETAIL`). La diferencia son archivos viejos que solo sirven para el *time travel*.
# MAGIC - **`intentar(sql)`**: ejecuta un SQL que **esperamos que falle** y muestra solo el **tipo de error**, sin detener el notebook.
# MAGIC
# MAGIC También preparamos un **inicio limpio**: si ya ejecutaste el lab antes, se borran las carpetas de las tablas de hoy.
# MAGIC
# MAGIC **Qué esperar:** `Listo: volumen /Volumes/workspace/lab_delta/archivos vacío`.

# COMMAND ----------

BASE = "/Volumes/workspace/lab_delta/archivos"     # carpeta del volumen donde viven las tablas de hoy

def ver_archivos(tabla, subcarpeta=""):
    """Lista recursivamente los archivos de una tabla Delta por ruta y los clasifica."""
    raiz = f"{BASE}/{tabla}"
    filas = []
    def recorrer(ruta):
        for f in dbutils.fs.ls(ruta):                      # dbutils.fs.ls devuelve archivos y carpetas
            if f.isDir():
                recorrer(f.path)                            # entra a las subcarpetas (mes=10/, _delta_log/...)
                continue
            nombre = f.name
            if nombre.startswith("deletion_vector"): tipo = "deletion vector"
            elif "_change_data" in f.path:            tipo = "change data (CDF)"
            elif "checkpoint" in nombre:               tipo = "checkpoint"
            elif nombre.endswith(".parquet") and "_delta_log" not in f.path: tipo = "datos (Parquet)"
            elif nombre.endswith(".json"):             tipo = "log (JSON)"
            elif nombre.endswith(".crc"):              tipo = "checksum (CRC)"
            else:                                      tipo = "otro"
            carpeta = f.path.split(raiz)[-1].rsplit("/", 1)[0] or "/"   # carpeta relativa a la tabla
            filas.append((carpeta, nombre, tipo, round(f.size / 1024, 1)))
    recorrer(f"{raiz}/{subcarpeta}" if subcarpeta else raiz)
    df = spark.createDataFrame(filas, "carpeta string, archivo string, tipo string, tamano_kb double")
    display(df.orderBy("carpeta", "tipo", "archivo"))

def resumen_archivos(tabla):
    """Parquet de datos en disco vs. Parquet que usa la versión actual de la tabla."""
    raiz = f"{BASE}/{tabla}"
    en_disco = 0
    def recorrer(ruta):
        nonlocal en_disco
        for f in dbutils.fs.ls(ruta):
            if f.isDir():
                if not f.name.startswith(("_delta_log", "_change_data")): recorrer(f.path)
            elif f.name.endswith(".parquet"):
                en_disco += 1
    recorrer(raiz)
    activos = spark.sql(f"DESCRIBE DETAIL delta.`{raiz}`").first()["numFiles"]
    print(f"{tabla}: {en_disco} Parquet en disco · {activos} en la versión actual · {en_disco - activos} solo para time travel")

def intentar(sql):
    """Ejecuta un SQL que esperamos que falle y muestra el tipo de error."""
    try:
        df = spark.sql(sql)
        df.limit(20).collect()        # fuerza la ejecución (spark.sql es perezoso con los SELECT)
        display(df)
        print("✅ Se ejecutó sin error")
    except Exception as e:
        msg = str(e)
        clase = msg[msg.find("[") + 1: msg.find("]")] if "[" in msg else type(e).__name__
        print(f"❌ Error esperado: {clase}")
        print("   " + msg.split("\n")[0][:300])

# Inicio limpio: borra las carpetas de las tablas de este laboratorio si existen
for carpeta in ["ventas_basica", "solo_parquet", "ventas_mes", "ventas_liquid", "clientes"]:
    dbutils.fs.rm(f"{BASE}/{carpeta}", True)            # True = recursivo (borra la carpeta completa)
print(f"Listo: volumen {BASE} vacío")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 0.3 · Datos sintéticos: la vista `ventas_sinteticas`
# MAGIC No usamos archivos de otras clases: **generamos** las ventas con SQL.
# MAGIC - **`range(3000000)`** produce una columna `id` con los números 0 … 2 999 999: una fila por venta.
# MAGIC - Con ese `id` calculamos cada columna de forma **determinística** (siempre da lo mismo):
# MAGIC   - `fecha`: 1 de septiembre de 2026 + (`id % 91`) días → ventas de **septiembre, octubre y noviembre**.
# MAGIC   - `mes`: el mes de la fecha (9, 10 u 11). Será la **columna de partición** en la sección 2.
# MAGIC   - `id_cliente`: 1 … 5 000, repartido con `hash` para que parezca aleatorio.
# MAGIC   - `ciudad`, `producto`: se eligen de una lista con `element_at(array(...), posición)`.
# MAGIC   - `cantidad` (1 … 10) y `precio` (1 000 … 9 999 pesos).
# MAGIC - Es una **vista temporal** (`TEMP VIEW`): no guarda datos, solo la consulta. Vive mientras dure la sesión del notebook.
# MAGIC
# MAGIC **Qué esperar:** 5 ventas de ejemplo y luego el conteo por mes: 989 013 (sep), 1 021 977 (oct) y 989 010 (nov) = 3 000 000.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW ventas_sinteticas AS
# MAGIC SELECT
# MAGIC   id + 1                                                        AS id_venta,
# MAGIC   date_add(DATE'2026-09-01', CAST(id % 91 AS INT))              AS fecha,
# MAGIC   month(date_add(DATE'2026-09-01', CAST(id % 91 AS INT)))       AS mes,
# MAGIC   CAST(pmod(hash(id, 'cliente'), 5000) + 1 AS INT)              AS id_cliente,
# MAGIC   element_at(array('Bogotá', 'Medellín', 'Cali', 'Barranquilla'),
# MAGIC              CAST(pmod(hash(id, 'ciudad'), 4) + 1 AS INT))      AS ciudad,
# MAGIC   element_at(array('Café', 'Té', 'Chocolate', 'Galletas', 'Panela'),
# MAGIC              CAST(pmod(hash(id, 'producto'), 5) + 1 AS INT))    AS producto,
# MAGIC   CAST(pmod(hash(id, 'cantidad'), 10) + 1 AS INT)               AS cantidad,
# MAGIC   CAST(pmod(hash(id, 'precio'), 9000) + 1000 AS DECIMAL(10,2))  AS precio
# MAGIC FROM range(3000000);
# MAGIC
# MAGIC SELECT * FROM ventas_sinteticas LIMIT 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT mes, count(*) AS ventas FROM ventas_sinteticas GROUP BY mes ORDER BY mes

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Crear una tabla Delta y explorar su almacenamiento
# MAGIC ### 1.1 · Crear la tabla `ventas_basica`
# MAGIC - **`CREATE TABLE delta.`ruta``** crea una tabla Delta **vacía** en esa carpeta del volumen. Definimos columnas y tipos
# MAGIC   como en cualquier `CREATE TABLE`; `USING DELTA` es opcional (Delta es el formato por defecto) pero lo dejamos explícito.
# MAGIC - Una tabla vacía **no tiene datos**, pero **ya existe**: Delta escribe la **versión 0** en el `_delta_log`.
# MAGIC
# MAGIC **Qué esperar:** `OK`.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE delta.`/Volumes/workspace/lab_delta/archivos/ventas_basica` (
# MAGIC   id_venta   BIGINT,
# MAGIC   fecha      DATE,
# MAGIC   mes        INT,
# MAGIC   id_cliente INT,
# MAGIC   ciudad     STRING,
# MAGIC   producto   STRING,
# MAGIC   cantidad   INT,
# MAGIC   precio     DECIMAL(10,2)
# MAGIC ) USING DELTA

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1.2 · ¿Qué archivos creó? — `LIST` en SQL
# MAGIC - **`LIST 'ruta'`** es un comando **SQL** que lista el contenido de una carpeta de un volumen (nombre, tamaño, fecha).
# MAGIC   No entra a las subcarpetas.
# MAGIC - En la raíz de la tabla solo hay **`_delta_log/`**: todavía no hay datos, así que no hay Parquet.
# MAGIC - Dentro de `_delta_log/` está **`00000000000000000000.json`**: el **commit de la versión 0** (el número tiene 20
# MAGIC   dígitos). El `.crc` es un *checksum* con un resumen de la tabla en esa versión (número de archivos, tamaño…).
# MAGIC   `_staged_commits/` es una carpeta de trabajo interna de Databricks: puedes ignorarla.
# MAGIC
# MAGIC > En serverless **no** se puede usar el comando mágico `%fs` (se ejecuta como Scala y serverless no lo admite).
# MAGIC > Las alternativas son `LIST` en SQL y `dbutils.fs.ls` en Python.
# MAGIC
# MAGIC **Qué esperar:** primera celda, solo `_delta_log/`; segunda celda, `00000000000000000000.json`, su `.crc` y `_staged_commits/`.

# COMMAND ----------

# MAGIC %sql
# MAGIC LIST '/Volumes/workspace/lab_delta/archivos/ventas_basica'

# COMMAND ----------

# MAGIC %sql
# MAGIC LIST '/Volumes/workspace/lab_delta/archivos/ventas_basica/_delta_log'

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1.3 · Primer `INSERT`: aparece el primer Parquet
# MAGIC - Insertamos las **primeras 1 000 ventas** sintéticas.
# MAGIC - Una escritura genera **uno o más archivos Parquet** con los datos y **un commit nuevo** en `_delta_log`
# MAGIC   (`…01.json` = versión 1). El commit dice «agrega este Parquet a la tabla».
# MAGIC - Usamos `ver_archivos` (Python + `dbutils.fs.ls`) porque recorre también las subcarpetas.
# MAGIC
# MAGIC **Qué esperar:** `num_inserted_rows = 1000`; luego **1 Parquet** de datos (~17 KB) en `/` y **2 JSON** en `/_delta_log`
# MAGIC (versiones 0 y 1), cada uno con su `.crc`.

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO delta.`/Volumes/workspace/lab_delta/archivos/ventas_basica`
# MAGIC SELECT * FROM ventas_sinteticas WHERE id_venta <= 1000

# COMMAND ----------

ver_archivos("ventas_basica")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1.4 · Segundo `INSERT`: otro Parquet, otra versión
# MAGIC - Delta **nunca modifica** un Parquet existente: cada escritura agrega **archivos nuevos**.
# MAGIC - Insertamos 500 ventas más y volvemos a listar.
# MAGIC
# MAGIC **Qué esperar:** ahora hay **2 Parquet** y **3 JSON** (versiones 0, 1 y 2).

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO delta.`/Volumes/workspace/lab_delta/archivos/ventas_basica`
# MAGIC SELECT * FROM ventas_sinteticas WHERE id_venta BETWEEN 1001 AND 1500

# COMMAND ----------

ver_archivos("ventas_basica")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1.5 · Leer el `_delta_log` con SQL
# MAGIC Los commits son **JSON**, así que los podemos consultar como cualquier archivo con `read_files`:
# MAGIC - Cada línea del JSON es una **acción**: `commitInfo` (qué operación fue), `add` (un Parquet que **entra** a la tabla),
# MAGIC   `remove` (uno que **sale**), `metaData` (esquema) o `protocol`.
# MAGIC - Le damos a `read_files` el **esquema** de las acciones que nos interesan (`schema => …`) para que funcione aunque
# MAGIC   todavía no exista ninguna acción `remove`.
# MAGIC - `_metadata.file_name` es una **columna oculta** con el nombre del archivo del que salió cada fila → el número de versión.
# MAGIC - En `add.stats` Delta guarda **estadísticas** de cada Parquet: número de filas y **mínimo / máximo** de cada columna.
# MAGIC   Con ellas Delta **se salta archivos** al filtrar (*data skipping*, sección 2).
# MAGIC
# MAGIC **Qué esperar:** una fila por **acción `add`**: versión 1 → un Parquet con `numRecords = 1000`; versión 2 → uno con 500.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   _metadata.file_name                       AS commit,
# MAGIC   add.path                                  AS parquet_agregado,
# MAGIC   add.size                                  AS bytes,
# MAGIC   get_json_object(add.stats, '$.numRecords') AS filas,
# MAGIC   get_json_object(add.stats, '$.minValues.id_venta') AS id_min,
# MAGIC   get_json_object(add.stats, '$.maxValues.id_venta') AS id_max
# MAGIC FROM read_files(
# MAGIC   '/Volumes/workspace/lab_delta/archivos/ventas_basica/_delta_log/*.json',
# MAGIC   format => 'json')
# MAGIC WHERE add IS NOT NULL
# MAGIC ORDER BY commit

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1.6 · El historial y el detalle de la tabla
# MAGIC - **`DESCRIBE HISTORY`** resume el `_delta_log`: una fila por **versión**, con la operación (`CREATE TABLE`, `WRITE`…),
# MAGIC   quién y cuándo, y métricas (`operationMetrics`: filas y archivos escritos).
# MAGIC - **`DESCRIBE DETAIL`** muestra la tabla **hoy**: formato `delta`, ubicación, **`numFiles`** (Parquet que usa la
# MAGIC   versión actual) y `sizeInBytes`.
# MAGIC
# MAGIC **Qué esperar:** historial con versiones 0 (`CREATE TABLE`), 1 y 2 (`WRITE`); detalle con `numFiles = 2`.

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY delta.`/Volumes/workspace/lab_delta/archivos/ventas_basica`

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE DETAIL delta.`/Volumes/workspace/lab_delta/archivos/ventas_basica`

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1.7 · ¿Por qué no basta con leer los Parquet?
# MAGIC - Borramos las ventas de **Cali** con `DELETE`. Delta **no reescribe** los Parquet: crea un pequeño archivo
# MAGIC   **`deletion_vector_….bin`** que marca qué filas ya no existen.
# MAGIC - Si intentas leer la carpeta **como Parquet** (`parquet.`ruta``), Databricks **lo impide**
# MAGIC   (`DELTA_INVALID_FORMAT`): detecta el `_delta_log` y te obliga a leerla como Delta. Es una protección.
# MAGIC - Para ver qué hay «en crudo», **copiamos los 2 Parquet que escribieron los `INSERT`** (los que el `_delta_log`
# MAGIC   agregó en las versiones 1 y 2) a otra carpeta sin `_delta_log` (`solo_parquet`) con `dbutils.fs.cp`, y la leemos
# MAGIC   como Parquet: aparecen **todas** las filas, incluidas las borradas. Leída **como Delta**, Spark consulta primero el
# MAGIC   `_delta_log` y aplica el deletion vector.
# MAGIC - **Conclusión:** el `_delta_log` es lo que convierte una carpeta de Parquet en una **tabla**.
# MAGIC - Después de un `DELETE`, Databricks puede lanzar solo un **`OPTIMIZE` automático** (*auto compaction*): por eso en la
# MAGIC   lista final puede aparecer un tercer Parquet y una versión 4 que tú no ejecutaste.
# MAGIC
# MAGIC **Qué esperar:** el `DELETE` borra 382 filas; `parquet.`…`` → **`DELTA_INVALID_FORMAT`**; se copian 2 Parquet;
# MAGIC Parquet en crudo = **1 500** filas; tabla Delta = **1 118**. En la lista de archivos aparece un **`deletion vector`**.

# COMMAND ----------

# MAGIC %sql
# MAGIC DELETE FROM delta.`/Volumes/workspace/lab_delta/archivos/ventas_basica` WHERE ciudad = 'Cali'

# COMMAND ----------

intentar("SELECT count(*) FROM parquet.`/Volumes/workspace/lab_delta/archivos/ventas_basica`")

# COMMAND ----------

# 1) Qué Parquet agregaron los INSERT: acciones "add" de los commits 1 y 2 del _delta_log
commits = [f"{BASE}/ventas_basica/_delta_log/{v:020d}.json" for v in (1, 2)]   # 00000000000000000001.json, ...02.json
originales = [r["path"] for r in spark.read.json(commits).where("add IS NOT NULL").select("add.path").collect()]

# 2) Copiarlos a una carpeta sin _delta_log
for nombre in originales:
    dbutils.fs.cp(f"{BASE}/ventas_basica/{nombre}", f"{BASE}/solo_parquet/{nombre}")
print("Parquet copiados:", len(dbutils.fs.ls(f"{BASE}/solo_parquet")))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'Parquet en crudo (sin el log)' AS lectura, count(*) AS filas
# MAGIC FROM parquet.`/Volumes/workspace/lab_delta/archivos/solo_parquet`
# MAGIC UNION ALL
# MAGIC SELECT 'Tabla Delta (con el log)', count(*)
# MAGIC FROM delta.`/Volumes/workspace/lab_delta/archivos/ventas_basica`

# COMMAND ----------

ver_archivos("ventas_basica")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Particionar, insertar, `OPTIMIZE` y Z-order
# MAGIC ### 2.1 · Tabla `ventas_mes` particionada por mes
# MAGIC - **`PARTITIONED BY (mes)`** guarda los datos en **una carpeta por cada valor** de `mes`, con nombre
# MAGIC   **`columna=valor`**: `mes=9/`, `mes=10/`, `mes=11/`.
# MAGIC - Cargamos las **3 000 000** de ventas sintéticas (~1 millón por mes).
# MAGIC - **Recomendación oficial:** Databricks aconseja **no particionar tablas de menos de 1 TB** y que cada partición tenga al
# MAGIC   menos 1 GB. Aquí particionamos 3 millones de filas solo **para ver cómo funciona**; en la sección 6 veremos la
# MAGIC   alternativa recomendada (liquid clustering).
# MAGIC
# MAGIC **Qué esperar:** `OK` y luego `num_inserted_rows = 3000000` (tarda unos segundos).

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE delta.`/Volumes/workspace/lab_delta/archivos/ventas_mes` (
# MAGIC   id_venta BIGINT, fecha DATE, mes INT, id_cliente INT,
# MAGIC   ciudad STRING, producto STRING, cantidad INT, precio DECIMAL(10,2)
# MAGIC ) USING DELTA
# MAGIC PARTITIONED BY (mes)

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO delta.`/Volumes/workspace/lab_delta/archivos/ventas_mes`
# MAGIC SELECT * FROM ventas_sinteticas

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.2 · Las carpetas clave=valor
# MAGIC - `LIST` sobre la tabla muestra **una carpeta por mes** además de `_delta_log/`.
# MAGIC - `LIST` sobre `mes=10/` muestra el Parquet de octubre (~8,6 MB).
# MAGIC - El valor de `mes` **no se guarda dentro** del Parquet: está en el **nombre de la carpeta**.
# MAGIC
# MAGIC **Qué esperar:** `_delta_log/`, `mes=10/`, `mes=11/`, `mes=9/`; dentro de `mes=10/`, **1 Parquet**.

# COMMAND ----------

# MAGIC %sql
# MAGIC LIST '/Volumes/workspace/lab_delta/archivos/ventas_mes'

# COMMAND ----------

# MAGIC %sql
# MAGIC LIST '/Volumes/workspace/lab_delta/archivos/ventas_mes/mes=10'

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.3 · Partition pruning: leer solo una carpeta
# MAGIC - Si filtras por la columna de partición, Spark **solo abre las carpetas** que cumplen el filtro.
# MAGIC - `_metadata.file_path` es otra columna oculta: la **ruta del Parquet** del que viene cada fila. Contamos las rutas
# MAGIC   distintas de las ventas de octubre.
# MAGIC - En el plan (`EXPLAIN FORMATTED`) busca **`PartitionFilters: [… (mes = 10)]`**: el filtro se aplica a las **carpetas**,
# MAGIC   antes de leer.
# MAGIC
# MAGIC **Qué esperar:** 1 ruta, que contiene `/mes=10/`; en el plan, `PartitionFilters` con `mes = 10`.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT DISTINCT _metadata.file_path AS parquet_leido
# MAGIC FROM delta.`/Volumes/workspace/lab_delta/archivos/ventas_mes`
# MAGIC WHERE mes = 10

# COMMAND ----------

# MAGIC %sql
# MAGIC EXPLAIN FORMATTED
# MAGIC SELECT sum(cantidad) FROM delta.`/Volumes/workspace/lab_delta/archivos/ventas_mes` WHERE mes = 10

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.4 · Cada `INSERT` crea un Parquet nuevo
# MAGIC - Hacemos **3 inserts pequeños** en octubre (como llegarían ventas sueltas a lo largo del día).
# MAGIC - Cada `INSERT` es una **transacción**: un Parquet nuevo **dentro de `mes=10/`** y un commit nuevo en `_delta_log`.
# MAGIC - Resultado: muchos **archivos pequeños**. Con miles de ellos, abrir cada archivo cuesta más que leer sus datos:
# MAGIC   es el **problema de los archivos pequeños** que resuelve `OPTIMIZE`.
# MAGIC
# MAGIC **Qué esperar:** cada celda inserta 1 fila; luego `mes=10/` tiene **4 Parquet**: el grande (~8,6 MB) y tres de ~2 KB.

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO delta.`/Volumes/workspace/lab_delta/archivos/ventas_mes`
# MAGIC VALUES (3000001, DATE'2026-10-31', 10, 2500, 'Bogotá', 'Café', 3, 4500.00)

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO delta.`/Volumes/workspace/lab_delta/archivos/ventas_mes`
# MAGIC VALUES (3000002, DATE'2026-10-31', 10, 2500, 'Cali', 'Té', 1, 3200.00)

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO delta.`/Volumes/workspace/lab_delta/archivos/ventas_mes`
# MAGIC VALUES (3000003, DATE'2026-10-31', 10, 1200, 'Medellín', 'Panela', 6, 2100.00)

# COMMAND ----------

ver_archivos("ventas_mes", "mes=10")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.5 · `OPTIMIZE`: compactar los archivos pequeños
# MAGIC - **`OPTIMIZE`** junta los Parquet pequeños de cada partición en archivos más grandes (*bin-packing*).
# MAGIC - En `metrics` mira **`numFilesAdded`** (archivos nuevos) y **`numFilesRemoved`** (archivos que dejan de usarse) y
# MAGIC   **`partitionsOptimized`**.
# MAGIC - **Lo importante para hoy:** `OPTIMIZE` **no borra** los Parquet viejos del disco. Solo escribe en el `_delta_log`
# MAGIC   acciones **`remove`**: la versión nueva ya no los usa, pero **siguen ahí** para el time travel. Los borra `VACUUM` (sección 3).
# MAGIC
# MAGIC **Qué esperar:** `numFilesAdded = 1`, `numFilesRemoved = 4` (los 4 de octubre). En `mes=10/` ahora hay **5 Parquet**
# MAGIC en disco; `resumen_archivos` dice **7 en disco · 3 en la versión actual · 4 solo para time travel**.

# COMMAND ----------

# MAGIC %sql
# MAGIC OPTIMIZE delta.`/Volumes/workspace/lab_delta/archivos/ventas_mes`

# COMMAND ----------

ver_archivos("ventas_mes", "mes=10")
resumen_archivos("ventas_mes")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.6 · Lo que anotó el `_delta_log`
# MAGIC Resumimos **cada commit**: qué operación fue y cuántos Parquet **agregó** (`add`) y **quitó** (`remove`).
# MAGIC
# MAGIC **Qué esperar:** versión 1 `WRITE` con 3 `add` (un Parquet por mes); versiones 2-4 `WRITE` con 1 `add` cada una;
# MAGIC versión 5 `OPTIMIZE` con **1 `add` y 4 `remove`**.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   _metadata.file_name        AS commit,
# MAGIC   max(commitInfo.operation)  AS operacion,
# MAGIC   count(add)                 AS parquet_agregados,
# MAGIC   count(remove)              AS parquet_quitados
# MAGIC FROM read_files(
# MAGIC   '/Volumes/workspace/lab_delta/archivos/ventas_mes/_delta_log/*.json',
# MAGIC   format => 'json',
# MAGIC   schema => 'commitInfo STRUCT<operation STRING>, add STRUCT<path STRING>, remove STRUCT<path STRING>')
# MAGIC GROUP BY commit
# MAGIC ORDER BY commit

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.7 · Data skipping: ¿en qué archivos está el cliente 2500?
# MAGIC - Delta guarda el **mínimo y máximo** de cada columna por Parquet. Al filtrar `id_cliente = 2500`, se **salta** los
# MAGIC   archivos cuyo rango no incluye el 2500 (*data skipping*).
# MAGIC - Agrupamos por **`_metadata.file_name`** para ver el rango real de `id_cliente` en cada Parquet de octubre.
# MAGIC - Hoy octubre está en **un solo Parquet** con clientes del 1 al 5 000: para buscar al 2500 hay que leer **todo** el archivo.
# MAGIC
# MAGIC **Qué esperar:** 1 archivo, `cliente_min = 1`, `cliente_max = 5000`, 1 021 980 filas.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT _metadata.file_name AS parquet,
# MAGIC        min(id_cliente) AS cliente_min, max(id_cliente) AS cliente_max, count(*) AS filas
# MAGIC FROM delta.`/Volumes/workspace/lab_delta/archivos/ventas_mes`
# MAGIC WHERE mes = 10
# MAGIC GROUP BY _metadata.file_name
# MAGIC ORDER BY cliente_min

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.8 · Z-order: ordenar por `id_cliente`
# MAGIC - **`OPTIMIZE … ZORDER BY (id_cliente)`** reescribe los Parquet **ordenando** las filas por `id_cliente`. Así cada
# MAGIC   archivo cubre un **rango pequeño** de clientes y el data skipping descarta más archivos.
# MAGIC - Para **verlo** con pocos datos bajamos el tamaño objetivo de archivo a **1 MB** (`delta.targetFileSize`). En producción
# MAGIC   no hace falta: Databricks elige el tamaño según el tamaño de la tabla.
# MAGIC - **Z-order no aplica a columnas de partición** (el valor ya está en la carpeta). Lo comprobamos con `intentar`.
# MAGIC
# MAGIC **Qué esperar:** propiedades `OK`; `ZORDER BY (mes)` → **`DELTA_ZORDERING_ON_PARTITION_COLUMN`**; el Z-order sobre
# MAGIC `id_cliente` reescribe los 3 meses (`numFilesRemoved = 3`, `numFilesAdded = 24`: **8 por mes**).

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE delta.`/Volumes/workspace/lab_delta/archivos/ventas_mes`
# MAGIC SET TBLPROPERTIES ('delta.targetFileSize' = '1mb')

# COMMAND ----------

intentar("OPTIMIZE delta.`/Volumes/workspace/lab_delta/archivos/ventas_mes` ZORDER BY (mes)")

# COMMAND ----------

# MAGIC %sql
# MAGIC OPTIMIZE delta.`/Volumes/workspace/lab_delta/archivos/ventas_mes`
# MAGIC ZORDER BY (id_cliente)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.9 · El efecto del Z-order
# MAGIC - Repetimos la consulta de rangos: ahora octubre está en **varios Parquet** y cada uno cubre **un tramo** de clientes.
# MAGIC - Contamos en cuántos Parquet está el cliente 2500: Delta solo tiene que leer **ese** archivo.
# MAGIC
# MAGIC **Qué esperar:** 8 archivos con rangos consecutivos (1-642, 642-1245, 1245-1881…; los cortes exactos pueden
# MAGIC variar); el cliente 2500 aparece en **1** archivo.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT _metadata.file_name AS parquet,
# MAGIC        min(id_cliente) AS cliente_min, max(id_cliente) AS cliente_max, count(*) AS filas
# MAGIC FROM delta.`/Volumes/workspace/lab_delta/archivos/ventas_mes`
# MAGIC WHERE mes = 10
# MAGIC GROUP BY _metadata.file_name
# MAGIC ORDER BY cliente_min

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(DISTINCT _metadata.file_path) AS parquet_con_el_cliente_2500
# MAGIC FROM delta.`/Volumes/workspace/lab_delta/archivos/ventas_mes`
# MAGIC WHERE mes = 10 AND id_cliente = 2500

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.10 · ¿Y los archivos en disco?
# MAGIC Después de dos `OPTIMIZE`, la carpeta `mes=10/` acumula los Parquet **de todas las versiones**: los 4 originales, el
# MAGIC compactado y los nuevos del Z-order. Solo los últimos forman la versión actual.
# MAGIC
# MAGIC **Qué esperar:** `mes=10/` con 13 Parquet; `resumen_archivos` dice **31 en disco · 24 en la versión actual · 7 solo para time travel**.

# COMMAND ----------

ver_archivos("ventas_mes", "mes=10")
resumen_archivos("ventas_mes")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · `VACUUM`: borrar los Parquet que ya nadie usa
# MAGIC ### 3.1 · `DRY RUN` con la retención por defecto
# MAGIC - **`VACUUM`** borra del disco los Parquet que **no usa la versión actual** y que fueron retirados hace **más** que la
# MAGIC   retención (**7 días** por defecto, propiedad `delta.deletedFileRetentionDuration`).
# MAGIC - **`DRY RUN`** solo **lista** lo que borraría, sin borrar.
# MAGIC - Los archivos que retiró el `OPTIMIZE` tienen minutos de antigüedad, no 7 días.
# MAGIC
# MAGIC **Qué esperar:** resultado **vacío**: no hay nada que borrar todavía.

# COMMAND ----------

# MAGIC %sql
# MAGIC VACUUM delta.`/Volumes/workspace/lab_delta/archivos/ventas_mes` DRY RUN

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3.2 · La protección de los 7 días
# MAGIC - `RETAIN 0 HOURS` le pide a `VACUUM` borrar **todo** lo que no use la versión actual.
# MAGIC - Delta lo **impide**: si otra consulta o escritura estuviera usando esos archivos, la tabla podría **corromperse**.
# MAGIC   En serverless tampoco se puede desactivar esta comprobación con una configuración de Spark.
# MAGIC
# MAGIC **Qué esperar:** **`DELTA_VACUUM_RETENTION_PERIOD_TOO_SHORT`**.

# COMMAND ----------

intentar("VACUUM delta.`/Volumes/workspace/lab_delta/archivos/ventas_mes` RETAIN 0 HOURS")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3.3 · Solo para aprender: retención de 0 horas
# MAGIC - Para **ver** el efecto hoy, bajamos la retención **de esta tabla de práctica** a 0 horas con la propiedad
# MAGIC   `delta.deletedFileRetentionDuration`.
# MAGIC - ⚠️ **Nunca hagas esto en una tabla real**: perderías el time travel y podrías romper lecturas en curso.
# MAGIC - Primero `DRY RUN` (qué borraría) y luego `VACUUM` de verdad.
# MAGIC
# MAGIC **Qué esperar:** el `DRY RUN` lista **7** Parquet: los 4 que compactó el `OPTIMIZE` y los 3 que reescribió el Z-order.
# MAGIC Después del `VACUUM`, `mes=10/` solo tiene sus 8 Parquet actuales y `resumen_archivos` dice **24 en disco · 24 en la versión actual · 0 solo para time travel**.

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE delta.`/Volumes/workspace/lab_delta/archivos/ventas_mes`
# MAGIC SET TBLPROPERTIES ('delta.deletedFileRetentionDuration' = '0 hours')

# COMMAND ----------

# MAGIC %sql
# MAGIC VACUUM delta.`/Volumes/workspace/lab_delta/archivos/ventas_mes` DRY RUN

# COMMAND ----------

# MAGIC %sql
# MAGIC VACUUM delta.`/Volumes/workspace/lab_delta/archivos/ventas_mes`

# COMMAND ----------

ver_archivos("ventas_mes", "mes=10")
resumen_archivos("ventas_mes")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3.4 · Volver a la retención normal
# MAGIC Devolvemos la retención a **7 días** (el valor por defecto). Mientras está en 0 horas, Delta **bloquea** todo time travel
# MAGIC a versiones anteriores (`DELTA_UNSUPPORTED_TIME_TRAVEL_BEYOND_DELETED_FILE_RETENTION_DURATION`), y en la sección 4 lo necesitamos.
# MAGIC
# MAGIC **Qué esperar:** `OK`.

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE delta.`/Volumes/workspace/lab_delta/archivos/ventas_mes`
# MAGIC SET TBLPROPERTIES ('delta.deletedFileRetentionDuration' = '7 days')

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Time travel con `OPTIMIZE` y `VACUUM`
# MAGIC ### 4.1 · El historial completo
# MAGIC Cada fila es una **versión** que en teoría podemos consultar con **`VERSION AS OF n`**. Ubica estas versiones; las
# MAGIC usaremos en las celdas siguientes (si tus números son distintos, cámbialos en esas celdas):
# MAGIC
# MAGIC | Versión | Operación | Notas |
# MAGIC |---|---|---|
# MAGIC | 1 | `WRITE` | carga inicial, 3 Parquet |
# MAGIC | 4 | `WRITE` | último de los 3 inserts pequeños |
# MAGIC | 5 | `OPTIMIZE` | compactación |
# MAGIC | 7 | `OPTIMIZE` | Z-order (`zOrderBy` en `operationParameters`) |
# MAGIC | 8 · 9 | `SET TBLPROPERTIES` | retención 0 horas → 7 días |
# MAGIC
# MAGIC > `VACUUM` no aparece como versión: no cambia el **contenido** de la tabla, solo borra archivos que ninguna versión
# MAGIC > actual usa.
# MAGIC
# MAGIC **Qué esperar:** versiones 0 a 9.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT version, timestamp, operation, operationParameters, operationMetrics
# MAGIC FROM (DESCRIBE HISTORY delta.`/Volumes/workspace/lab_delta/archivos/ventas_mes`)
# MAGIC ORDER BY version

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4.2 · Viajar a una versión cuyos Parquet borró `VACUUM`
# MAGIC - La **versión 4** usaba los 4 Parquet de octubre que el `OPTIMIZE` retiró y que el `VACUUM` **borró**.
# MAGIC - El `_delta_log` sigue diciendo qué archivos formaban la versión 4, pero **ya no existen** → la lectura falla.
# MAGIC - Usamos `sum(cantidad)` y no `count(*)`: Delta puede responder un `count(*)` **solo con las estadísticas del log**,
# MAGIC   sin abrir los Parquet, y no veríamos el error.
# MAGIC
# MAGIC **Qué esperar:** **`FAILED_READ_FILE`** (el archivo no existe).

# COMMAND ----------

intentar("SELECT sum(cantidad) FROM delta.`/Volumes/workspace/lab_delta/archivos/ventas_mes` VERSION AS OF 4")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4.3 · Un cambio nuevo: `UPDATE` de precios en Bogotá
# MAGIC - Subimos **10 %** los precios de **noviembre en Bogotá** (una de cada cuatro filas de noviembre).
# MAGIC - Como solo cambia **parte** de cada Parquet, Delta no reescribe los archivos completos: escribe **Parquet nuevos
# MAGIC   pequeños** con las filas cambiadas y **deletion vectors** que marcan las filas viejas como borradas.
# MAGIC
# MAGIC - Los deletion vectors se guardan en la **raíz** de la tabla (no dentro de `mes=11/`): por eso listamos las dos carpetas.
# MAGIC
# MAGIC **Qué esperar:** 246 478 filas actualizadas; en la raíz aparece **un** archivo `deletion_vector_….bin` (~130 KB) que guarda
# MAGIC **8 deletion vectors**, uno por cada Parquet de noviembre; en `mes=11/`, **2 Parquet nuevos** junto a los 8 anteriores.

# COMMAND ----------

# MAGIC %sql
# MAGIC UPDATE delta.`/Volumes/workspace/lab_delta/archivos/ventas_mes`
# MAGIC SET precio = precio * 1.10
# MAGIC WHERE mes = 11 AND ciudad = 'Bogotá'

# COMMAND ----------

# MAGIC %sql
# MAGIC LIST '/Volumes/workspace/lab_delta/archivos/ventas_mes'

# COMMAND ----------

ver_archivos("ventas_mes", "mes=11")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4.4 · `OPTIMIZE` después del cambio
# MAGIC - Compactamos **solo noviembre** (`WHERE mes = 11` limita el `OPTIMIZE` a esa partición).
# MAGIC - El `OPTIMIZE` reescribe los Parquet con deletion vectors sin las filas marcadas y junta los archivos pequeños
# MAGIC   (`numDeletionVectorsRemoved` en las métricas). Los archivos anteriores quedan **retirados, no borrados**.
# MAGIC
# MAGIC - Mira el historial desde la versión 10: Databricks ya hizo un **`OPTIMIZE` automático** (*auto compaction*,
# MAGIC   `auto = true`) justo después del `UPDATE`, y el nuestro aparece después.
# MAGIC
# MAGIC **Qué esperar:** `numFilesAdded = 7`, `numFilesRemoved = 7`; historial: v10 `UPDATE` (con `numDeletionVectorsAdded`),
# MAGIC v11 `OPTIMIZE` automático, v12 nuestro `OPTIMIZE`; `resumen_archivos`: **34 en disco · 26 en la versión actual · 8 solo para time travel**.

# COMMAND ----------

# MAGIC %sql
# MAGIC OPTIMIZE delta.`/Volumes/workspace/lab_delta/archivos/ventas_mes` WHERE mes = 11

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT version, operation,
# MAGIC        operationParameters.auto                     AS automatico,
# MAGIC        operationMetrics.numDeletionVectorsAdded     AS deletion_vectors_agregados,
# MAGIC        operationMetrics.numAddedFiles               AS parquet_agregados,
# MAGIC        operationMetrics.numRemovedFiles             AS parquet_retirados
# MAGIC FROM (DESCRIBE HISTORY delta.`/Volumes/workspace/lab_delta/archivos/ventas_mes`)
# MAGIC WHERE version >= 10
# MAGIC ORDER BY version

# COMMAND ----------

resumen_archivos("ventas_mes")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4.5 · Time travel antes y después del `UPDATE` y del `OPTIMIZE`
# MAGIC Consultamos el total de precios de noviembre en Bogotá en tres versiones:
# MAGIC - **Versión 9:** antes del `UPDATE` (sus Parquet fueron retirados por el `UPDATE` y el `OPTIMIZE`, pero siguen en disco).
# MAGIC - **Versión 10:** justo después del `UPDATE` (Parquet + deletion vectors que los `OPTIMIZE` ya retiraron).
# MAGIC - **Versión actual (12):** después de los dos `OPTIMIZE`.
# MAGIC - Sintaxis equivalentes: `VERSION AS OF 9`, ``delta.`ruta@v9` `` y `TIMESTAMP AS OF 'fecha y hora'`.
# MAGIC
# MAGIC **Qué esperar:** las tres consultas **funcionan**: v9 = 1 353 645 128; v10 y actual = 1 489 009 640,80 (10 % más).
# MAGIC **Conclusión:** `OPTIMIZE` y `UPDATE` **no rompen** el time travel; `VACUUM` sí, cuando borra los archivos (4.2).

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'v9 · antes del UPDATE' AS version, sum(precio) AS total_bogota_noviembre
# MAGIC FROM delta.`/Volumes/workspace/lab_delta/archivos/ventas_mes` VERSION AS OF 9
# MAGIC WHERE mes = 11 AND ciudad = 'Bogotá'
# MAGIC UNION ALL
# MAGIC SELECT 'v10 · después del UPDATE', sum(precio)
# MAGIC FROM delta.`/Volumes/workspace/lab_delta/archivos/ventas_mes@v10`
# MAGIC WHERE mes = 11 AND ciudad = 'Bogotá'
# MAGIC UNION ALL
# MAGIC SELECT 'actual · después del OPTIMIZE', sum(precio)
# MAGIC FROM delta.`/Volumes/workspace/lab_delta/archivos/ventas_mes`
# MAGIC WHERE mes = 11 AND ciudad = 'Bogotá'

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · `RESTORE`: volver a una versión anterior
# MAGIC ### 5.1 · Restaurar la versión 9
# MAGIC - Supongamos que el aumento de precios fue un **error**. **`RESTORE TABLE … TO VERSION AS OF 9`** crea una **versión
# MAGIC   nueva** cuyo contenido es el de la versión 9. El historial **no se pierde**: el `UPDATE` sigue ahí.
# MAGIC - Métricas: **`num_restored_files`** (Parquet viejos que vuelven a la tabla) y **`num_removed_files`** (Parquet que salen).
# MAGIC
# MAGIC **Qué esperar:** `num_restored_files = 8` (los Parquet de noviembre de la versión 9) y `num_removed_files = 10`
# MAGIC (los que dejaron el `UPDATE` y los `OPTIMIZE`).

# COMMAND ----------

# MAGIC %sql
# MAGIC RESTORE TABLE delta.`/Volumes/workspace/lab_delta/archivos/ventas_mes` TO VERSION AS OF 9

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5.2 · ¿Qué pasó con los Parquet?
# MAGIC - **`RESTORE` no copia ni reescribe datos**: el commit nuevo solo tiene acciones `add` para los Parquet de la versión 9
# MAGIC   (que seguían en disco) y `remove` para los que dejó el `OPTIMIZE`.
# MAGIC - Por eso en disco hay **los mismos Parquet** que antes del `RESTORE`: ninguno nuevo.
# MAGIC - El total de precios vuelve al valor de la versión 9.
# MAGIC
# MAGIC **Qué esperar:** `resumen_archivos`: **34 en disco** (los mismos de 4.4: ninguno nuevo) · 24 en la versión actual · 10
# MAGIC solo para time travel; el commit 13 `RESTORE` con 8 `add` y 10 `remove`; el total de Bogotá vuelve a 1 353 645 128.

# COMMAND ----------

resumen_archivos("ventas_mes")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   _metadata.file_name        AS commit,
# MAGIC   max(commitInfo.operation)  AS operacion,
# MAGIC   count(add)                 AS parquet_agregados,
# MAGIC   count(remove)              AS parquet_quitados
# MAGIC FROM read_files(
# MAGIC   '/Volumes/workspace/lab_delta/archivos/ventas_mes/_delta_log/*.json',
# MAGIC   format => 'json',
# MAGIC   schema => 'commitInfo STRUCT<operation STRING>, add STRUCT<path STRING>, remove STRUCT<path STRING>')
# MAGIC GROUP BY commit
# MAGIC ORDER BY commit

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT sum(precio) AS total_bogota_noviembre
# MAGIC FROM delta.`/Volumes/workspace/lab_delta/archivos/ventas_mes`
# MAGIC WHERE mes = 11 AND ciudad = 'Bogotá'

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5.3 · `RESTORE` también necesita los archivos
# MAGIC Intentamos restaurar la **versión 4**, cuyos Parquet borró el `VACUUM`. Igual que el time travel, falla.
# MAGIC
# MAGIC **Qué esperar:** error `SparkException`: *«Tried to Restore the table to a previous state where files have been
# MAGIC deleted manually or by VACUUM»*.

# COMMAND ----------

intentar("RESTORE TABLE delta.`/Volumes/workspace/lab_delta/archivos/ventas_mes` TO VERSION AS OF 4")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 · Liquid clustering
# MAGIC ### 6.1 · Una tabla sin particiones ni orden: `ventas_liquid`
# MAGIC - **Liquid clustering** reemplaza a las particiones y al Z-order: agrupa los datos por una o varias **claves de
# MAGIC   clustering** (hasta 4) **sin crear carpetas**, y las claves **se pueden cambiar** sin reescribir la tabla.
# MAGIC - Empezamos con una tabla **normal** creada con **CTAS** (`CREATE TABLE … AS SELECT`) a partir de las ventas sintéticas,
# MAGIC   con archivos de 1 MB para poder ver el efecto.
# MAGIC - Miramos el rango de `id_cliente` de cada Parquet: sin orden, **cada archivo tiene clientes del 1 al 5 000**.
# MAGIC
# MAGIC **Qué esperar:** `OK`; **8 Parquet** de ~3,2 MB en la **raíz** (sin carpetas `mes=`); cada uno con `cliente_min = 1` y
# MAGIC `cliente_max = 5000`; el cliente 2500 aparece en los **8** archivos.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE delta.`/Volumes/workspace/lab_delta/archivos/ventas_liquid`
# MAGIC TBLPROPERTIES ('delta.targetFileSize' = '1mb')
# MAGIC AS SELECT * FROM ventas_sinteticas

# COMMAND ----------

ver_archivos("ventas_liquid")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT _metadata.file_name AS parquet, min(id_cliente) AS cliente_min, max(id_cliente) AS cliente_max, count(*) AS filas
# MAGIC FROM delta.`/Volumes/workspace/lab_delta/archivos/ventas_liquid`
# MAGIC GROUP BY _metadata.file_name ORDER BY cliente_min, parquet

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(DISTINCT _metadata.file_path) AS parquet_con_el_cliente_2500
# MAGIC FROM delta.`/Volumes/workspace/lab_delta/archivos/ventas_liquid`
# MAGIC WHERE id_cliente = 2500

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6.2 · Activar el clustering: `ALTER TABLE … CLUSTER BY`
# MAGIC - **`ALTER TABLE … CLUSTER BY (id_cliente)`** convierte la tabla en una tabla con liquid clustering. Es **instantáneo**:
# MAGIC   no reescribe ningún archivo.
# MAGIC - `DESCRIBE DETAIL` muestra la clave en **`clusteringColumns`**.
# MAGIC
# MAGIC **Qué esperar:** `clusteringColumns = ["id_cliente"]` y el mismo `numFiles` de antes.

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE delta.`/Volumes/workspace/lab_delta/archivos/ventas_liquid` CLUSTER BY (id_cliente)

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE DETAIL delta.`/Volumes/workspace/lab_delta/archivos/ventas_liquid`

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6.3 · `OPTIMIZE FULL`: agrupar los datos existentes
# MAGIC - Los datos **nuevos** se agrupan al escribir o con `OPTIMIZE`. Para reagrupar **todo** lo que ya existía se usa
# MAGIC   **`OPTIMIZE … FULL`** (también después de cambiar las claves).
# MAGIC - Repetimos la consulta de rangos y el conteo del cliente 2500.
# MAGIC
# MAGIC **Qué esperar:** `numFilesRemoved = 8`, `numFilesAdded = 32` (~1 MB cada uno); después, rangos **consecutivos y sin
# MAGIC solaparse** (por ejemplo 1-169, 170-314…; los cortes varían) y el cliente 2500 en **1** archivo de 32.

# COMMAND ----------

# MAGIC %sql
# MAGIC OPTIMIZE delta.`/Volumes/workspace/lab_delta/archivos/ventas_liquid` FULL

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT _metadata.file_name AS parquet, min(id_cliente) AS cliente_min, max(id_cliente) AS cliente_max, count(*) AS filas
# MAGIC FROM delta.`/Volumes/workspace/lab_delta/archivos/ventas_liquid`
# MAGIC GROUP BY _metadata.file_name ORDER BY cliente_min, parquet

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(DISTINCT _metadata.file_path) AS parquet_con_el_cliente_2500
# MAGIC FROM delta.`/Volumes/workspace/lab_delta/archivos/ventas_liquid`
# MAGIC WHERE id_cliente = 2500

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6.4 · Liquid clustering no se mezcla con Z-order
# MAGIC Una tabla con liquid clustering **no acepta** `ZORDER BY` (tampoco particiones): el clustering ya decide el orden.
# MAGIC Para cambiar las claves se usa otro `ALTER TABLE … CLUSTER BY (…)` y luego `OPTIMIZE … FULL`.
# MAGIC
# MAGIC **Qué esperar:** **`DELTA_CLUSTERING_WITH_ZORDER_BY`**.

# COMMAND ----------

intentar("OPTIMIZE delta.`/Volumes/workspace/lab_delta/archivos/ventas_liquid` ZORDER BY (id_cliente)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7 · Change Data Feed (CDF)
# MAGIC ### 7.1 · Tabla `clientes` con CDF activado
# MAGIC - El **Change Data Feed** registra **qué filas cambiaron** en cada versión: inserciones, actualizaciones (antes y
# MAGIC   después) y borrados. Sirve para procesar **solo lo nuevo** en vez de releer toda la tabla.
# MAGIC - Se activa con la propiedad **`delta.enableChangeDataFeed = true`**. Solo registra cambios **desde** que se activa.
# MAGIC - Tabla pequeña de 5 clientes sintéticos.
# MAGIC
# MAGIC **Qué esperar:** `OK` y `num_inserted_rows = 5`.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE delta.`/Volumes/workspace/lab_delta/archivos/clientes` (
# MAGIC   id_cliente INT, nombre STRING, ciudad STRING, segmento STRING
# MAGIC ) USING DELTA
# MAGIC TBLPROPERTIES (delta.enableChangeDataFeed = true);
# MAGIC
# MAGIC INSERT INTO delta.`/Volumes/workspace/lab_delta/archivos/clientes` VALUES
# MAGIC   (1, 'Ana',    'Bogotá',       'Oro'),
# MAGIC   (2, 'Luis',   'Cali',         'Plata'),
# MAGIC   (3, 'Sara',   'Medellín',     'Plata'),
# MAGIC   (4, 'Pedro',  'Barranquilla', 'Bronce'),
# MAGIC   (5, 'Marta',  'Bogotá',       'Bronce');

# COMMAND ----------

# MAGIC %md
# MAGIC ### 7.2 · Un `UPDATE` y un `DELETE`
# MAGIC - Ana se muda a Cali (`UPDATE`) y Pedro se da de baja (`DELETE`).
# MAGIC - Mira los archivos: aparece la carpeta **`_change_data/`** con Parquet `cdc-…` que guardan las filas cambiadas.
# MAGIC   También verás **deletion vectors** (`.bin`): marcan las filas viejas sin reescribir el Parquet.
# MAGIC - Databricks puede hacer **compactaciones automáticas** después de estos cambios: por eso en el historial pueden
# MAGIC   aparecer versiones `OPTIMIZE` que tú no ejecutaste.
# MAGIC
# MAGIC **Qué esperar:** 1 fila actualizada y 1 borrada; en la lista, `_change_data/` con al menos un Parquet `cdc-…`.

# COMMAND ----------

# MAGIC %sql
# MAGIC UPDATE delta.`/Volumes/workspace/lab_delta/archivos/clientes` SET ciudad = 'Cali' WHERE id_cliente = 1;
# MAGIC DELETE FROM delta.`/Volumes/workspace/lab_delta/archivos/clientes` WHERE id_cliente = 4;

# COMMAND ----------

ver_archivos("clientes")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 7.3 · Leer los cambios con `table_changes`
# MAGIC - **`table_changes('tabla', versión_inicial)`** devuelve las filas que cambiaron **desde** esa versión, con tres columnas extra:
# MAGIC   - **`_change_type`**: `insert`, `update_preimage` (antes), `update_postimage` (después) o `delete`.
# MAGIC   - **`_commit_version`** y **`_commit_timestamp`**: en qué versión y cuándo.
# MAGIC - Para una tabla por ruta, el nombre es ``'delta.`ruta`'`` (entre comillas simples).
# MAGIC
# MAGIC **Qué esperar:** 5 `insert` (versión 1), el `update_preimage`/`update_postimage` de Ana (Bogotá → Cali) y el
# MAGIC `delete` de Pedro.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT _commit_version, _change_type, id_cliente, nombre, ciudad
# MAGIC FROM table_changes('delta.`/Volumes/workspace/lab_delta/archivos/clientes`', 1)
# MAGIC ORDER BY _commit_version, id_cliente, _change_type

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8 · `MERGE INTO`: actualizar, insertar y borrar en una sola operación
# MAGIC ### 8.1 · Las novedades del CRM
# MAGIC Llega un lote de novedades con una columna **`accion`**:
# MAGIC - Luis se muda a Pasto (**`U`**, actualizar) · Sara pasa a segmento Oro (**`U`**) · llega Eva (**cliente nuevo**) · Marta se da de baja (**`D`**).
# MAGIC
# MAGIC **Qué esperar:** 4 filas.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW novedades_clientes AS
# MAGIC SELECT * FROM VALUES
# MAGIC   (2, 'Luis',  'Pasto',    'Plata', 'U'),
# MAGIC   (3, 'Sara',  'Medellín', 'Oro',   'U'),
# MAGIC   (6, 'Eva',   'Cali',     'Bronce','U'),
# MAGIC   (5, 'Marta', 'Bogotá',   'Bronce','D')
# MAGIC AS t(id_cliente, nombre, ciudad, segmento, accion);
# MAGIC
# MAGIC SELECT * FROM novedades_clientes;

# COMMAND ----------

# MAGIC %md
# MAGIC ### 8.2 · El `MERGE`
# MAGIC - **`MERGE INTO destino USING origen ON condición`** compara cada fila del origen con el destino por la llave
# MAGIC   (`id_cliente`) y aplica la **primera** cláusula `WHEN` que se cumpla:
# MAGIC   - `WHEN MATCHED AND accion = 'D' THEN DELETE` → existe y viene marcado para borrar.
# MAGIC   - `WHEN MATCHED THEN UPDATE SET …` → existe: se actualiza.
# MAGIC   - `WHEN NOT MATCHED THEN INSERT …` → no existe: se inserta.
# MAGIC - Todo ocurre en **una sola transacción** (una sola versión). Es el famoso **upsert**.
# MAGIC
# MAGIC **Qué esperar:** `num_updated_rows = 2`, `num_inserted_rows = 1`, `num_deleted_rows = 1`.

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO delta.`/Volumes/workspace/lab_delta/archivos/clientes` AS destino
# MAGIC USING novedades_clientes AS origen
# MAGIC ON destino.id_cliente = origen.id_cliente
# MAGIC WHEN MATCHED AND origen.accion = 'D' THEN
# MAGIC   DELETE
# MAGIC WHEN MATCHED THEN
# MAGIC   UPDATE SET ciudad = origen.ciudad, segmento = origen.segmento
# MAGIC WHEN NOT MATCHED THEN
# MAGIC   INSERT (id_cliente, nombre, ciudad, segmento)
# MAGIC   VALUES (origen.id_cliente, origen.nombre, origen.ciudad, origen.segmento)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 8.3 · La tabla y sus archivos después del `MERGE`
# MAGIC - La tabla queda con 5 clientes: Ana (Cali), Luis (Pasto), Sara (Oro), Eva (nueva). Pedro y Marta ya no están.
# MAGIC - En los archivos: un **Parquet nuevo** con las filas actualizadas e insertadas, un **deletion vector** nuevo que marca
# MAGIC   las filas viejas y un Parquet **`cdc-…` nuevo** en `_change_data/`.
# MAGIC
# MAGIC **Qué esperar:** 4 filas en la tabla; en la lista, más Parquet, deletion vectors y archivos de `_change_data` que en 7.2.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM delta.`/Volumes/workspace/lab_delta/archivos/clientes` ORDER BY id_cliente

# COMMAND ----------

ver_archivos("clientes")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 8.4 · El `MERGE` visto desde el CDF y el historial
# MAGIC - Filtramos `table_changes` a la versión del `MERGE`. La subconsulta sobre **`DESCRIBE HISTORY`** busca esa versión
# MAGIC   por nosotros, así no hay que escribir el número a mano.
# MAGIC - En `DESCRIBE HISTORY`, `operationMetrics` del `MERGE` repite los conteos: `numTargetRowsUpdated`, `numTargetRowsInserted`, `numTargetRowsDeleted`.
# MAGIC
# MAGIC **Qué esperar:** 6 filas de cambio: `update_preimage`/`update_postimage` de Luis y Sara, `insert` de Eva y `delete` de Marta.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT _commit_version, _change_type, id_cliente, nombre, ciudad, segmento
# MAGIC FROM table_changes('delta.`/Volumes/workspace/lab_delta/archivos/clientes`', 1)
# MAGIC WHERE _commit_version = (
# MAGIC   SELECT max(version)
# MAGIC   FROM (DESCRIBE HISTORY delta.`/Volumes/workspace/lab_delta/archivos/clientes`)
# MAGIC   WHERE operation = 'MERGE')
# MAGIC ORDER BY id_cliente, _change_type

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT version, operation, operationMetrics
# MAGIC FROM (DESCRIBE HISTORY delta.`/Volumes/workspace/lab_delta/archivos/clientes`)
# MAGIC ORDER BY version

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9 · Retos y limpieza
# MAGIC **Retos** (resuélvelos en celdas nuevas, en SQL):
# MAGIC 1. Inserta 3 ventas sueltas en `mes=9` de `ventas_mes`, lista `mes=9/` y compáctalo con `OPTIMIZE … WHERE mes = 9`.
# MAGIC    ¿Cuántos Parquet hay en disco y cuántos usa la versión actual?
# MAGIC 2. En `ventas_liquid`, cuenta en cuántos Parquet aparece el cliente 2500 **en octubre** (`mes = 10`) después del `OPTIMIZE FULL`.
# MAGIC 3. Borra por error todos los clientes de `clientes`, comprueba con `table_changes` qué se borró y recupéralos con `RESTORE`.
# MAGIC 4. Escribe un `MERGE` que solo **inserte** clientes nuevos (sin `WHEN MATCHED`) y comprueba en el CDF que solo hay `insert`.
# MAGIC
# MAGIC **Limpieza:** la última celda borra el schema `lab_delta` con su volumen y **todos** sus archivos. Está comentada para
# MAGIC que no la ejecutes por accidente: quita el `--` cuando ya no necesites el laboratorio.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- DROP SCHEMA IF EXISTS workspace.lab_delta CASCADE