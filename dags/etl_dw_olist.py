"""ETL del Data Warehouse de Olist (ventas y pagos) para Apache Airflow.

Flujo:
  1. Extracción:      verifica los 9 CSV de Olist en DATA_DIR/raw.
  2. Esquema:         crea la base DW_Olist y sus tablas (sql/01_modelo_dimensional.sql).
  3. Transformación:  pandas limpia los datos, asigna claves sustitutas y genera
                      un archivo por tabla del DW en DATA_DIR/stage.
  4. Carga:           bcp carga los archivos en SQL Server (primero dimensiones, luego hechos).
  5. Validación:      compara filas cargadas con filas esperadas y revisa integridad.

Es una carga completa: cada ejecución borra y vuelve a crear las tablas del DW.
SQL Server corre en Windows; Airflow corre en WSL y usa sqlcmd.exe y bcp.exe de
Windows con autenticación de Windows (-E / -T).
"""
from __future__ import annotations

import logging
import re
import subprocess
from datetime import datetime
from pathlib import Path

import pandas as pd

try:  # Airflow 3
    from airflow.sdk import DAG, task
except ImportError:  # Airflow 2
    from airflow import DAG
    from airflow.decorators import task


# ---------------------------------------------------------------------------
# Configuración
# ---------------------------------------------------------------------------
DAG_DIR = Path(__file__).resolve().parent
SQL_DIR = DAG_DIR / "sql"
DATA_DIR = Path("/home/dayana/airflow/data/olist")
RAW_DIR = DATA_DIR / "raw"
STAGE_DIR = DATA_DIR / "stage"

# "lpc:" = memoria compartida. Sin el servicio SQL Browser, conectar a una instancia
# con nombre por "localhost\INSTANCIA" espera un timeout de unos 2 minutos.
SQL_SERVER = r"lpc:localhost\SQLEXPRESS01"
DW_NAME = "DW_Olist"
SQL_TOOLS = Path("/mnt/c/Program Files/Microsoft SQL Server/Client SDK/ODBC/170/Tools/Binn")
SQLCMD = SQL_TOOLS / "SQLCMD.EXE"
BCP = SQL_TOOLS / "bcp.exe"

ARCHIVOS = {
    "orders": ("olist_orders_dataset.csv",
               ["order_id", "customer_id", "order_status", "order_purchase_timestamp",
                "order_delivered_customer_date", "order_estimated_delivery_date"]),
    "items": ("olist_order_items_dataset.csv",
              ["order_id", "order_item_id", "product_id", "seller_id", "price", "freight_value"]),
    "payments": ("olist_order_payments_dataset.csv",
                 ["order_id", "payment_sequential", "payment_type", "payment_installments", "payment_value"]),
    "customers": ("olist_customers_dataset.csv",
                  ["customer_id", "customer_unique_id", "customer_zip_code_prefix", "customer_city", "customer_state"]),
    "sellers": ("olist_sellers_dataset.csv",
                ["seller_id", "seller_zip_code_prefix", "seller_city", "seller_state"]),
    "products": ("olist_products_dataset.csv",
                 ["product_id", "product_category_name", "product_photos_qty", "product_weight_g",
                  "product_length_cm", "product_height_cm", "product_width_cm"]),
    "geolocation": ("olist_geolocation_dataset.csv",
                    ["geolocation_zip_code_prefix", "geolocation_lat", "geolocation_lng"]),
    "translation": ("product_category_name_translation.csv",
                    ["product_category_name", "product_category_name_english"]),
    "reviews": ("olist_order_reviews_dataset.csv", ["review_id", "order_id", "review_score"]),
}

# Debe coincidir con los INSERT de DIM_TIPO_PAGO en sql/01_modelo_dimensional.sql
TIPO_PAGO_KEY = {"credit_card": 1, "debit_card": 2, "boleto": 3, "voucher": 4, "not_defined": 5}

DIAS = ["Lunes", "Martes", "Miércoles", "Jueves", "Viernes", "Sábado", "Domingo"]
MESES = ["Enero", "Febrero", "Marzo", "Abril", "Mayo", "Junio", "Julio",
         "Agosto", "Septiembre", "Octubre", "Noviembre", "Diciembre"]

# Orden de carga: las dimensiones antes que los hechos (por las claves foráneas)
DIMENSIONES = ["DIM_PRODUCTO", "DIM_CLIENTE", "DIM_VENDEDOR", "DIM_TIEMPO"]
HECHOS = ["FACT_VENTAS", "FACT_PAGOS"]


# ---------------------------------------------------------------------------
# Funciones auxiliares
# ---------------------------------------------------------------------------
def leer_csv(nombre: str) -> pd.DataFrame:
    """Lee un CSV de Olist como texto (conserva ceros a la izquierda de los códigos postales)."""
    archivo, columnas = ARCHIVOS[nombre]
    return pd.read_csv(RAW_DIR / archivo, usecols=columnas, dtype=str, keep_default_na=False, na_values=[""],
                       encoding="utf-8-sig")


def guardar_stage(df: pd.DataFrame, tabla: str) -> dict[str, str | int]:
    """Escribe el archivo de carga: separador |, sin encabezado, vacío = NULL."""
    STAGE_DIR.mkdir(parents=True, exist_ok=True)
    ruta = STAGE_DIR / f"{tabla}.txt"
    df.to_csv(ruta, sep="|", header=False, index=False, lineterminator="\n", encoding="utf-8", na_rep="")
    logging.info("%s: %d filas transformadas -> %s", tabla, len(df), ruta)
    return {"tabla": tabla, "ruta": str(ruta), "filas": len(df)}


def entero(serie: pd.Series) -> pd.Series:
    return pd.to_numeric(serie, errors="coerce").round().astype("Int64")


def clave_tiempo(fechas: pd.Series) -> pd.Series:
    return fechas.dt.strftime("%Y%m%d").astype("int64")


def sqlcmd(*args: str, base: str | None = DW_NAME) -> str:
    comando = [str(SQLCMD), "-S", SQL_SERVER, "-E", "-b", "-I", "-W", "-f", "65001"]
    if base:
        comando += ["-d", base]
    resultado = subprocess.run(comando + list(args), capture_output=True, text=True, encoding="utf-8", errors="replace")
    if resultado.returncode != 0:
        raise RuntimeError(f"sqlcmd falló:\n{resultado.stdout}\n{resultado.stderr}")
    return resultado.stdout


def consulta(sql: str) -> list[list[str]]:
    salida = sqlcmd("-h", "-1", "-s", "|", "-Q", "SET NOCOUNT ON; " + sql)
    return [linea.strip().split("|") for linea in salida.splitlines() if linea.strip()]


def ruta_windows(ruta: str) -> str:
    return subprocess.run(["wslpath", "-w", ruta], capture_output=True, text=True, check=True).stdout.strip()


def bcp_cargar(tabla: str, ruta: str, esperadas: int) -> int:
    comando = [str(BCP), f"dbo.{tabla}", "in", ruta_windows(ruta), "-S", SQL_SERVER, "-T", "-d", DW_NAME,
               "-c", "-C", "65001", "-t", "|", "-r", "0x0a", "-k", "-b", "20000", "-m", "1"]
    resultado = subprocess.run(comando, capture_output=True, text=True, encoding="utf-8", errors="replace")
    copiadas = re.search(r"(\d+) rows copied", resultado.stdout)
    copiadas = int(copiadas.group(1)) if copiadas else 0
    if resultado.returncode != 0 or copiadas != esperadas:
        raise RuntimeError(f"bcp {tabla}: {copiadas} de {esperadas} filas.\n{resultado.stdout}\n{resultado.stderr}")
    logging.info("%s: %d filas cargadas", tabla, copiadas)
    return copiadas


def mapa_claves(tabla: str, columna_origen: str, columna_key: str) -> dict[str, int]:
    """Lee el archivo de una dimensión ya transformada y devuelve {id_origen: clave_sustituta}."""
    columnas = {"DIM_PRODUCTO": 9, "DIM_CLIENTE": 8, "DIM_VENDEDOR": 7}[tabla]
    df = pd.read_csv(STAGE_DIR / f"{tabla}.txt", sep="|", header=None, dtype=str, usecols=[0, 1],
                     names=list(range(columnas)), keep_default_na=False)
    return dict(zip(df[1], df[0].astype(int)))


# ---------------------------------------------------------------------------
# DAG
# ---------------------------------------------------------------------------
with DAG(
    dag_id="etl_dw_olist",
    description="Carga el Data Warehouse de Olist (2 hechos y 5 dimensiones) en SQL Server",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    tags=["proyecto_final", "etl", "olist", "data_warehouse"],
) as dag:

    # ----------------------------- EXTRACCIÓN -----------------------------
    @task
    def verificar_archivos() -> dict[str, int]:
        filas = {}
        for nombre, (archivo, columnas) in ARCHIVOS.items():
            ruta = RAW_DIR / archivo
            if not ruta.is_file():
                raise FileNotFoundError(f"No se encontró el archivo de entrada: {ruta}")
            encabezado = pd.read_csv(ruta, nrows=0, encoding="utf-8-sig").columns
            faltan = set(columnas) - set(encabezado)
            if faltan:
                raise ValueError(f"{archivo}: faltan columnas {sorted(faltan)}")
            filas[archivo] = len(pd.read_csv(ruta, usecols=[0], dtype=str, encoding="utf-8-sig"))
            logging.info("%s: %d filas", archivo, filas[archivo])
        return filas

    @task
    def crear_esquema_dw() -> str:
        sqlcmd("-Q", f"IF DB_ID('{DW_NAME}') IS NULL CREATE DATABASE {DW_NAME};", base="master")
        sqlcmd("-i", ruta_windows(str(SQL_DIR / "01_modelo_dimensional.sql")))
        logging.info("Base %s y tablas del modelo dimensional creadas", DW_NAME)
        return DW_NAME

    # --------------------------- TRANSFORMACIÓN ---------------------------
    @task
    def transformar_dim_producto(_: dict) -> dict:
        productos = leer_csv("products")
        traduccion = leer_csv("translation")
        df = productos.merge(traduccion, on="product_category_name", how="left")
        df["categoria_pt"] = df["product_category_name"].fillna("sin_categoria")
        # Si la categoría no tiene traducción se usa el nombre en portugués
        df["categoria_en"] = df["product_category_name_english"].fillna(df["categoria_pt"])
        df.loc[df["categoria_pt"] == "sin_categoria", "categoria_en"] = "no_category"
        df = df.sort_values("product_id").reset_index(drop=True)
        df.insert(0, "producto_key", range(1, len(df) + 1))
        salida = pd.DataFrame({
            "producto_key": df["producto_key"],
            "product_id_origen": df["product_id"],
            "categoria_pt": df["categoria_pt"],
            "categoria_en": df["categoria_en"],
            "peso_g": entero(df["product_weight_g"]),
            "largo_cm": entero(df["product_length_cm"]),
            "alto_cm": entero(df["product_height_cm"]),
            "ancho_cm": entero(df["product_width_cm"]),
            "cantidad_fotos": entero(df["product_photos_qty"]),
        })
        return guardar_stage(salida, "DIM_PRODUCTO")

    def coordenadas_por_cp() -> pd.DataFrame:
        """Promedia las coordenadas de cada código postal (geolocation tiene varias por CP)."""
        geo = leer_csv("geolocation")
        geo["lat"] = pd.to_numeric(geo["geolocation_lat"], errors="coerce")
        geo["lng"] = pd.to_numeric(geo["geolocation_lng"], errors="coerce")
        return (geo.groupby("geolocation_zip_code_prefix", as_index=False)[["lat", "lng"]].mean()
                .rename(columns={"geolocation_zip_code_prefix": "cp"}))

    @task
    def transformar_dim_cliente(_: dict) -> dict:
        df = leer_csv("customers").sort_values("customer_id").reset_index(drop=True)
        df = df.merge(coordenadas_por_cp(), left_on="customer_zip_code_prefix", right_on="cp", how="left")
        salida = pd.DataFrame({
            "cliente_key": range(1, len(df) + 1),
            "customer_id_origen": df["customer_id"],
            "customer_unique_id": df["customer_unique_id"],
            "codigo_postal": df["customer_zip_code_prefix"].str.zfill(5),
            "ciudad": df["customer_city"].str.strip().str.title(),
            "estado": df["customer_state"].str.upper(),
            "latitud": df["lat"].round(6),
            "longitud": df["lng"].round(6),
        })
        logging.info("Clientes sin coordenadas: %d", salida["latitud"].isna().sum())
        return guardar_stage(salida, "DIM_CLIENTE")

    @task
    def transformar_dim_vendedor(_: dict) -> dict:
        df = leer_csv("sellers").sort_values("seller_id").reset_index(drop=True)
        df = df.merge(coordenadas_por_cp(), left_on="seller_zip_code_prefix", right_on="cp", how="left")
        salida = pd.DataFrame({
            "vendedor_key": range(1, len(df) + 1),
            "seller_id_origen": df["seller_id"],
            "codigo_postal": df["seller_zip_code_prefix"].str.zfill(5),
            "ciudad": df["seller_city"].str.strip().str.title(),
            "estado": df["seller_state"].str.upper(),
            "latitud": df["lat"].round(6),
            "longitud": df["lng"].round(6),
        })
        return guardar_stage(salida, "DIM_VENDEDOR")

    @task
    def transformar_dim_tiempo(_: dict) -> dict:
        compras = pd.to_datetime(leer_csv("orders")["order_purchase_timestamp"])
        fechas = pd.Series(pd.date_range(compras.min().normalize(), compras.max().normalize(), freq="D"))
        salida = pd.DataFrame({
            "tiempo_key": clave_tiempo(fechas),
            "fecha": fechas.dt.strftime("%Y-%m-%d"),
            "dia": fechas.dt.day,
            "dia_semana": fechas.dt.weekday.map(lambda d: DIAS[d]),
            "mes": fechas.dt.month,
            "nombre_mes": fechas.dt.month.map(lambda m: MESES[m - 1]),
            "trimestre": fechas.dt.quarter,
            "anio": fechas.dt.year,
            "fin_de_semana": (fechas.dt.weekday >= 5).astype(int),
        })
        return guardar_stage(salida, "DIM_TIEMPO")

    def pedidos_con_claves() -> pd.DataFrame:
        pedidos = leer_csv("orders")
        compra = pd.to_datetime(pedidos["order_purchase_timestamp"])
        entrega = pd.to_datetime(pedidos["order_delivered_customer_date"])
        estimada = pd.to_datetime(pedidos["order_estimated_delivery_date"])
        pedidos["tiempo_key"] = clave_tiempo(compra.dt.normalize())
        pedidos["dias_entrega"] = (entrega.dt.normalize() - compra.dt.normalize()).dt.days.astype("Int64")
        pedidos["dias_retraso"] = (entrega.dt.normalize() - estimada.dt.normalize()).dt.days.astype("Int64")
        pedidos["cliente_key"] = pedidos["customer_id"].map(mapa_claves("DIM_CLIENTE", "customer_id", "cliente_key"))
        return pedidos

    def separar_rechazos(df: pd.DataFrame, claves: list[str], tabla: str) -> pd.DataFrame:
        """Separa filas cuyas claves no se encontraron en las dimensiones (integridad referencial)."""
        malas = df[claves].isna().any(axis=1)
        if malas.any():
            ruta = STAGE_DIR / f"{tabla}_rechazadas.csv"
            df[malas].to_csv(ruta, index=False)
            logging.warning("%s: %d filas rechazadas por claves faltantes -> %s", tabla, malas.sum(), ruta)
        return df[~malas].copy()

    @task
    def transformar_fact_ventas(*_: dict) -> dict:
        items = leer_csv("items")
        df = items.merge(pedidos_con_claves(), on="order_id", how="left")
        df["producto_key"] = df["product_id"].map(mapa_claves("DIM_PRODUCTO", "product_id", "producto_key"))
        df["vendedor_key"] = df["seller_id"].map(mapa_claves("DIM_VENDEDOR", "seller_id", "vendedor_key"))
        df = separar_rechazos(df, ["producto_key", "vendedor_key", "cliente_key", "tiempo_key"], "FACT_VENTAS")
        df = df.sort_values(["order_id", "order_item_id"]).reset_index(drop=True)
        precio = pd.to_numeric(df["price"]).round(2)
        flete = pd.to_numeric(df["freight_value"]).round(2)
        salida = pd.DataFrame({
            "venta_key": range(1, len(df) + 1),
            "producto_key": df["producto_key"].astype(int),
            "vendedor_key": df["vendedor_key"].astype(int),
            "cliente_key": df["cliente_key"].astype(int),
            "tiempo_key": df["tiempo_key"].astype(int),
            "order_id": df["order_id"],
            "order_item_id": df["order_item_id"].astype(int),
            "order_status": df["order_status"],
            "precio": precio.map("{:.2f}".format),
            "flete": flete.map("{:.2f}".format),
            "importe_total": (precio + flete).round(2).map("{:.2f}".format),
            "dias_entrega": df["dias_entrega"],
            "dias_retraso": df["dias_retraso"],
        })
        return guardar_stage(salida, "FACT_VENTAS")

    @task
    def transformar_fact_pagos(*_: dict) -> dict:
        pagos = leer_csv("payments")
        df = pagos.merge(pedidos_con_claves()[["order_id", "cliente_key", "tiempo_key"]], on="order_id", how="left")
        df["tipo_pago_key"] = df["payment_type"].map(TIPO_PAGO_KEY)
        df = separar_rechazos(df, ["cliente_key", "tiempo_key", "tipo_pago_key"], "FACT_PAGOS")
        df = df.sort_values(["order_id", "payment_sequential"]).reset_index(drop=True)
        salida = pd.DataFrame({
            "pago_key": range(1, len(df) + 1),
            "cliente_key": df["cliente_key"].astype(int),
            "tiempo_key": df["tiempo_key"].astype(int),
            "tipo_pago_key": df["tipo_pago_key"].astype(int),
            "order_id": df["order_id"],
            "payment_sequential": df["payment_sequential"].astype(int),
            "monto_pago": pd.to_numeric(df["payment_value"]).round(2).map("{:.2f}".format),
            "numero_cuotas": df["payment_installments"].astype(int),
            "contador_pago": 1,
        })
        return guardar_stage(salida, "FACT_PAGOS")

    # -------------------------------- CARGA --------------------------------
    @task
    def cargar_dimensiones(_esquema: str, *dims: dict) -> dict[str, int]:
        por_tabla = {d["tabla"]: d for d in dims}
        return {t: bcp_cargar(t, por_tabla[t]["ruta"], int(por_tabla[t]["filas"])) for t in DIMENSIONES}

    @task
    def cargar_hechos(_dims: dict, *hechos: dict) -> dict[str, int]:
        por_tabla = {h["tabla"]: h for h in hechos}
        return {t: bcp_cargar(t, por_tabla[t]["ruta"], int(por_tabla[t]["filas"])) for t in HECHOS}

    # ----------------------------- VALIDACIÓN ------------------------------
    @task
    def validar_carga(dims: dict[str, int], hechos: dict[str, int]) -> dict:
        esperadas = {**dims, **hechos, "DIM_TIPO_PAGO": len(TIPO_PAGO_KEY)}
        tablas = list(esperadas)
        filas = consulta(" UNION ALL ".join(f"SELECT '{t}', COUNT(*) FROM dbo.{t}" for t in tablas))
        en_bd = {t: int(n) for t, n in filas}
        for t in tablas:
            if en_bd[t] != esperadas[t]:
                raise ValueError(f"{t}: {en_bd[t]} filas en la base, se esperaban {esperadas[t]}")
            logging.info("OK %-14s %9d filas", t, en_bd[t])

        totales = consulta(
            "SELECT CAST(SUM(precio) AS DECIMAL(14,2)), CAST(SUM(flete) AS DECIMAL(14,2)), "
            "CAST(SUM(importe_total) AS DECIMAL(14,2)) FROM dbo.FACT_VENTAS "
            "UNION ALL SELECT CAST(SUM(monto_pago) AS DECIMAL(14,2)), 0, 0 FROM dbo.FACT_PAGOS")
        resumen = {"filas": en_bd, "ventas_precio": totales[0][0], "ventas_flete": totales[0][1],
                   "ventas_importe_total": totales[0][2], "pagos_monto": totales[1][0]}
        logging.info("Totales: %s", resumen)
        return resumen

    @task
    def reportar_resultado(resumen: dict) -> None:
        logging.info("ETL completo en %s (%s)", DW_NAME, SQL_SERVER)
        for tabla, n in resumen["filas"].items():
            logging.info("  %-14s %9d filas", tabla, n)
        logging.info("Ventas: precio R$ %s + flete R$ %s = R$ %s", resumen["ventas_precio"],
                     resumen["ventas_flete"], resumen["ventas_importe_total"])
        logging.info("Pagos: R$ %s", resumen["pagos_monto"])

    # ---------------------------- Dependencias -----------------------------
    archivos = verificar_archivos()
    esquema = crear_esquema_dw()
    archivos >> esquema

    dim_producto = transformar_dim_producto(archivos)
    dim_cliente = transformar_dim_cliente(archivos)
    dim_vendedor = transformar_dim_vendedor(archivos)
    dim_tiempo = transformar_dim_tiempo(archivos)

    fact_ventas = transformar_fact_ventas(dim_producto, dim_cliente, dim_vendedor, dim_tiempo)
    fact_pagos = transformar_fact_pagos(dim_cliente, dim_tiempo)

    dims_cargadas = cargar_dimensiones(esquema, dim_producto, dim_cliente, dim_vendedor, dim_tiempo)
    hechos_cargados = cargar_hechos(dims_cargadas, fact_ventas, fact_pagos)
    reportar_resultado(validar_carga(dims_cargadas, hechos_cargados))
