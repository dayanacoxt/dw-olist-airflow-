# Data Warehouse de Olist: ETL con Apache Airflow

Proyecto final de Data Warehousing. Autora: **Nicole Dayana Cox Terrazas**.

El DAG `etl_dw_olist` toma los CSV de comercio electrónico de Olist, los transforma con pandas
y los carga en un Data Warehouse en SQL Server.

![DAG en Airflow](docs/dag_etl_dw_olist.png)

## Estructura

| Ruta | Contenido |
|---|---|
| `dags/etl_dw_olist.py` | ETL principal (12 tareas) |
| `dags/sql/01_modelo_dimensional.sql` | Tablas, claves e índices del modelo |
| `dags/etl_ventas_diarias.py` | DAG de práctica con un CSV pequeño |
| `data/muestras/` | Primeras 5 filas de cada CSV en bruto |

## Dataset

[Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/olistbr/brazilian-ecommerce),
descargado desde [mara/mara-olist-ecommerce-data](https://github.com/mara/mara-olist-ecommerce-data).
Los datos tienen licencia [CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/) de Olist.
Los archivos completos no se incluyen en este repositorio por su tamaño.

## Modelo dimensional (constelación)

- **FACT_VENTAS** (1 fila por ítem de pedido): producto, vendedor, cliente, tiempo.
- **FACT_PAGOS** (1 fila por pago): cliente, tiempo, tipo de pago.
- **Dimensiones:** DIM_PRODUCTO, DIM_CLIENTE, DIM_VENDEDOR, DIM_TIEMPO, DIM_TIPO_PAGO.

## Flujo del ETL

1. `verificar_archivos`: comprueba los 9 CSV y sus columnas.
2. `crear_esquema_dw`: crea la base `DW_Olist` y sus tablas.
3. `transformar_*`: limpia datos, asigna claves sustitutas y genera un archivo por tabla.
4. `cargar_dimensiones` y `cargar_hechos`: carga con `bcp`.
5. `validar_carga` y `reportar_resultado`: compara filas y calcula totales.

Es una carga completa: cada ejecución borra y vuelve a crear las tablas.

## Resultados de la carga

| Tabla | Filas |
|---|---|
| DIM_PRODUCTO | 32.951 |
| DIM_CLIENTE | 99.441 |
| DIM_VENDEDOR | 3.095 |
| DIM_TIEMPO | 774 |
| DIM_TIPO_PAGO | 5 |
| FACT_VENTAS | 112.650 |
| FACT_PAGOS | 103.886 |

## Cómo ejecutarlo

Requisitos: Windows con SQL Server Express y sus herramientas `sqlcmd` y `bcp`, y Ubuntu en WSL2.

1. En Ubuntu: `pip install -r requirements.txt` (dentro de un entorno virtual).
2. Copiar la carpeta `dags` a `~/airflow/dags`.
3. Copiar los 9 CSV a `~/airflow/data/olist/raw`.
4. Ajustar en `etl_dw_olist.py` las variables `DATA_DIR`, `SQL_SERVER` y `SQL_TOOLS`.
5. Ejecutar `airflow standalone` y lanzar el DAG `etl_dw_olist` desde la interfaz web.
