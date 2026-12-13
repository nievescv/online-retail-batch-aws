# Online Retail II · Pipeline batch en AWS

Pipeline de datos **batch de extremo a extremo** sobre el histórico de transacciones de un e-commerce: del CSV crudo a un Data Lake limpio, catalogado y consultable, y de ahí a un cuadro de mando para negocio.

El proyecto no se queda en «montar servicios»: audita la calidad del origen, justifica cada transformación y mide el resultado. El 40 % de calidad inicial es tan parte del entregable como las consultas finales.

[![AWS](https://img.shields.io/badge/AWS-S3_%7C_Glue_%7C_Athena-FF9900?logo=amazonwebservices&logoColor=white)](#arquitectura)
[![Apache Spark](https://img.shields.io/badge/Apache_Spark-Parquet_%2B_Snappy-E25A1C?logo=apachespark&logoColor=white)](#procesamiento)
[![Power BI](https://img.shields.io/badge/Power_BI-F2C811?logo=powerbi&logoColor=black)](#resultados)
[![Licencia MIT](https://img.shields.io/badge/Licencia-MIT-blue)](LICENSE)

**[Memoria completa (PDF)](docs/memoria.pdf)** · [Consultas SQL](sql) · [Reglas de calidad](dqdl) · [Resultados](data/resultados)

---

## El problema

Una empresa de distribución minorista online acumula años de transacciones sin un control claro de qué ingresos son reales. En el fichero conviven ventas, devoluciones (cantidades negativas), ajustes con precio negativo, clientes anónimos y descripciones vacías. Sin depurar, cualquier informe de ingresos queda contaminado y las decisiones de compra o expansión se toman sobre una foto falsa.

El objetivo es construir una arquitectura que permita responder tres preguntas con datos defendibles:

- ¿Qué países sostienen realmente la facturación?
- ¿Qué referencias generan ingresos y cuáles son solo ruido?
- ¿Qué clientes concentran el valor del negocio?

Se elige **procesamiento batch** y no streaming: el análisis es histórico y estratégico, no requiere latencia de milisegundos. Montar Kinesis + Flink para este caso sería un sobrecoste técnico y económico injustificado.

## Arquitectura

![Arquitectura del pipeline](docs/arquitectura.png)

| Capa | Servicio | Responsabilidad |
|:--|:--|:--|
| Ingesta y almacenamiento | **Amazon S3** | Data Lake con zonas `raw/`, `quality/`, `processed/` y `athena-results/` |
| Descubrimiento | **AWS Glue Crawler + Data Catalog** | infiere el esquema del CSV y crea la tabla `raw` |
| Calidad | **AWS Glue Data Quality** | ruleset DQDL de 5 reglas sobre el dato bruto |
| Procesamiento | **AWS Glue Studio + Apache Spark** | filtra registros inválidos, normaliza el esquema y escribe Parquet |
| Explotación | **Amazon Athena** | tabla externa y consultas SQL serverless sobre el Data Lake |
| Visualización | **Power BI** | KPIs, mapa de ingresos, productos y LTV |

## Dataset

[Online Retail II](https://www.kaggle.com/datasets/mashlyn/online-retail-ii-uci) (UCI Machine Learning Repository), transacciones de una tienda online del Reino Unido entre 2009 y 2011.

- **1.067.371 transacciones**, 8 columnas y 43 países.
- Columnas: `Invoice`, `StockCode`, `Description`, `Quantity`, `InvoiceDate`, `Price`, `Customer ID`, `Country`.
- **243.007 filas sin `Customer ID`** (22,8 %): compras anónimas o datos perdidos.
- El CSV (~90 MB) **no se versiona** en el repositorio; se descarga desde Kaggle o UCI.

## Pipeline

### 1. Data Lake en S3

Bucket único del laboratorio (`uax-reto-batch-nieves`) con cuatro prefijos:

| Zona | Contenido |
|:--|:--|
| `raw/` | CSV original, sin tocar |
| `quality/` | resultados de las ejecuciones de Data Quality |
| `processed/` | Parquet limpio escrito por Spark |
| `athena-results/` | resultados de las consultas de Athena |

### 2. Catalogación

Crawler `crawler-retail-raw` sobre `s3://uax-reto-batch-nieves/raw/`, rol `LabRole`, base de datos `retail_batch_db`. El crawler infiere los 8 campos y los deja disponibles para Glue y Athena sin definir rutas a mano.

### 3. Calidad de datos (DQDL)

Ruleset [`dqdl/reglas_retail.dqdl`](dqdl/reglas_retail.dqdl), ejecutado desde la pestaña **Data quality** de la tabla:

| Regla | Estado | Detalle |
|:--|:--:|:--|
| `IsComplete "invoice"` | ✅ | completitud 1.0 |
| `IsComplete "customer_id"` | ❌ | el catálogo nombra la columna `customer id`; además, el origen tiene 243.007 filas sin cliente |
| `IsComplete "description"` | ✅ | completitud 1.0 |
| `ColumnValues "price" >= 0` | ❌ | precio mínimo −53.594,36 |
| `ColumnDataType "quantity" = "BIGINT"` | ❌ | el motor de DQ no evalúa esa regla en esta versión |

**Resultado: 40 % (2 de 5 reglas).** Leer el score como un número único sería engañoso: dos fallos son defectos reales del dato (precios negativos y clientes sin identificar) y uno es una limitación de la regla, no del fichero. Esa lectura regla a regla es la que justifica el paso siguiente.

![Resultado del ruleset: 40 %](docs/capturas/01-calidad-datos.png)

### 4. Procesamiento

Job visual `etl-retail-clean-batch` en Glue Studio, con 2 workers:

1. **Origen** — tabla `raw` del Data Catalog.
2. **Filter** — `price >= 0` y `invoice` no nulo. Elimina ajustes y precios corruptos; las devoluciones (cantidad negativa) se conservan para que la facturación sea neta.
3. **Change Schema** — `customer id` → `customer_id`; `quantity` a `long`; `price` a `double`. Sin nombres limpios y tipos correctos, Athena falla al leer.
4. **Destino S3** — `processed/`, formato **Parquet** con compresión **Snappy**.

El resultado son dos ficheros Parquet (uno por worker). El CSV original de ~90 MB se reduce a **menos de 7 MB**, y las consultas posteriores solo leen las columnas que necesitan.

![Job de Glue con salida Parquet + Snappy](docs/capturas/02-glue-parquet.png)

### 5. Explotación con Athena

Tabla externa sobre los Parquet ([DDL](sql/01_ddl_tabla.sql)) y tres consultas de negocio ([SQL](sql/02_consultas.sql)): ingresos por país, top de productos y LTV por cliente. La tabla es *schema-on-read*: no copia datos, solo proyecta el esquema sobre S3.

![Consulta de ingresos por país en Athena](docs/capturas/03-athena.png)

## Resultados

### KPIs

| Métrica | Valor |
|:--|--:|
| Ingresos · top 10 países | **18,96 M€** |
| Pedidos únicos | **52.610** |
| Unidades vendidas | **10,34 M** |
| Peso del Reino Unido | **87,2 %** de los ingresos del top 10 |

### Ingresos por país

| País | Pedidos | Unidades | Ingresos |
|:--|--:|--:|--:|
| Reino Unido | 49.103 | 8.692.870 | 16.541.260,04 € |
| Irlanda (EIRE) | 806 | 331.341 | 615.519,55 € |
| Países Bajos | 250 | 381.951 | 548.524,95 € |
| Alemania | 1.095 | 224.581 | 417.988,56 € |
| Francia | 746 | 184.952 | 328.191,80 € |
| Australia | 117 | 103.706 | 167.129,07 € |
| Suiza | 123 | 52.378 | 99.728,76 € |
| España | 188 | 45.156 | 91.859,48 € |
| Suecia | 129 | 87.875 | 87.809,42 € |
| Dinamarca | 53 | 235.218 | 65.741,09 € |

La dependencia del mercado británico es la conclusión geográfica más fuerte: cualquier estrategia de crecimiento pasa por consolidar allí y elegir muy bien dónde abrir el resto.

### Top 10 productos por ingresos

| Código | Producto | Unidades | Ingresos |
|:--|:--|--:|--:|
| 22423 | Regency Cakestand 3 Tier | 26.126 | 327.813,65 € |
| DOT | Dotcom Postage | 1.438 | 322.647,47 € |
| 85123A | White Hanging Heart T-Light Holder | 92.453 | 253.541,51 € |
| 47566 | Party Bunting | 28.110 | 147.948,50 € |
| 85099B | Jumbo Bag Red Retrospot | 77.671 | 146.689,00 € |
| 84879 | Assorted Colour Bird Ornament | 81.306 | 131.413,85 € |
| 22086 | Paper Chain Kit 50's Christmas | 35.985 | 121.662,14 € |
| POST | Postage | 5.158 | 112.341,00 € |
| 79321 | Chilli Lights | 16.702 | 84.854,16 € |
| 84347 | Rotating Silver Angels T-Light Holder | 13.775 | 73.814,72 € |

`DOT` y `POST` son **líneas de envío**, no producto: aparecen en el ranking porque comparten tabla. Para un análisis de margen habría que aislarlas y repetir la consulta solo con referencias de catálogo.

### Top 10 clientes por valor

| Cliente | Compras | Valor total |
|--:|--:|--:|
| 18102 | 153 | 598.215,22 € |
| 14646 | 164 | 523.342,07 € |
| 14156 | 202 | 296.564,69 € |
| 14911 | 510 | 270.248,53 € |
| 17450 | 61 | 233.579,39 € |
| 13694 | 164 | 190.825,52 € |
| 17511 | 85 | 171.885,98 € |
| 12415 | 33 | 143.269,29 € |
| 16684 | 65 | 141.502,25 € |
| 15061 | 138 | 136.391,48 € |

El top 10 de clientes concentra **2,71 M€ (14,3 %)**. El cliente 18102 aporta el 3,2 % de los ingresos por sí solo: hay negocio, pero también riesgo de concentración.

### Cuadro de mando

![Cuadro de mando](docs/capturas/04-cuadro-de-mando.png)

> Recreación del panel a partir de los CSV exportados de Athena. El `.pbix` no se incluye; la memoria documenta el paso a paso en Power BI.

### Comprobación de los resultados

```bash
python scripts/verificar_resultados.py
```

El script relee los tres CSV, recalcula los totales y falla si alguno no cuadra con las cifras de este README. No necesita dependencias: solo la biblioteca estándar.

## Estructura del repositorio

```text
.
├── data/resultados/          # CSV exportados de Athena (normalizados)
├── docs/
│   ├── capturas/             # evidencias del pipeline
│   ├── arquitectura.png
│   └── memoria.pdf           # memoria completa, 37 páginas
├── dqdl/reglas_retail.dqdl   # ruleset de AWS Glue Data Quality
├── sql/
│   ├── 01_ddl_tabla.sql      # base de datos y tabla externa
│   └── 02_consultas.sql      # consultas de explotación
├── scripts/
│   └── verificar_resultados.py
├── .gitattributes
├── .gitignore
├── LICENSE
└── README.md
```

## Cómo reproducirlo

1. **Descarga** el CSV de [Kaggle](https://www.kaggle.com/datasets/mashlyn/online-retail-ii-uci) o de [UCI](https://archive.ics.uci.edu/dataset/502/online+retail+ii).
2. **Crea** un bucket S3 con `raw/`, `quality/`, `processed/` y `athena-results/`, y sube el CSV a `raw/`.
3. **Cataloga** con un crawler sobre `raw/` y rol con permisos de S3 y Glue.
4. **Audita** pegando el ruleset de `dqdl/` en Data quality y lanzándolo.
5. **Transforma** con un job visual: Data Catalog → Filter (`price >= 0` y `invoice` no nulo) → Change Schema → S3 en Parquet + Snappy.
6. **Consulta** en Athena: ejecuta `sql/01_ddl_tabla.sql` y después `sql/02_consultas.sql`. Configura antes la ubicación de resultados en `athena-results/`.
7. **Visualiza** cargando los tres CSV de `data/resultados/` en Power BI.
8. **Comprueba** que las cifras cuadran con `python scripts/verificar_resultados.py`.

> **Nota de reproducción:** al exportar de Athena, las cifras grandes pueden salir en notación científica (`1.654126004E7`). Si se cargan como texto, el eje de Power BI se rompe. En este repositorio los CSV están normalizados a decimal; al repetir el flujo, exporta con `CAST(... AS DECIMAL(18,2))` o importa la columna como número decimal.
>
> El proyecto se ejecutó en un laboratorio de AWS Academy con el rol `LabRole` y 2 workers para no agotar la cuota. En una cuenta real, **S3, Glue y Athena tienen coste**: conviene borrar el bucket y los trabajos al terminar.

## Decisiones de diseño

- **Batch frente a streaming.** El caso de uso es analítico y mensual; la latencia no aporta valor y multiplica el coste.
- **Parquet + Snappy.** Pasar de ~90 MB en texto a menos de 7 MB no es cosmética: Athena factura por datos escaneados y solo lee las columnas necesarias.
- **Tabla externa, no copia.** Athena aplica el esquema en lectura; el dato sigue siendo del Data Lake y no se duplica.
- **Tipos explícitos.** `customer_id` como `bigint` evita el `HIVE_BAD_DATA` que aparece cuando Spark escribe `INT64` y Athena espera `string`.
- **Calidad antes de transformar.** El ruleset no es un trámite: descubre el precio negativo y el problema de nomenclatura que luego corrige el job.

## Limitaciones y siguientes pasos

- **Sin orquestación**: el crawler y el job se lanzan a mano. El siguiente paso natural es un Glue Workflow o Step Functions con disparo programado.
- **Sin particionado**: los Parquet no están particionados por año o país; con más volumen, hacerlo reduciría aún más el coste por consulta.
- **Sin infraestructura como código**: el laboratorio se montó por consola. Terraform o CDK harían el despliegue reproducible.
- **Devoluciones mezcladas**: se conservan las cantidades negativas para calcular facturación neta. Un análisis de margen debería separarlas con un campo `is_return`.
- **Solo ruta batch**: la otra ruta del enunciado (Kinesis + Managed Flink + Grafana) no se implementó; se eligió una y se documentó la decisión.

## Licencia y datos

Código, consultas y documentación bajo [licencia MIT](LICENSE).

El dataset **Online Retail II** pertenece a UCI Machine Learning Repository y se distribuye con licencia **CC BY 4.0**. Este repositorio no redistribuye el CSV original: solo enlaces de descarga y resultados agregados.

## Autora

**Nieves Casado Vicente** — ASIR · Big Data & IA · 2026/2027
