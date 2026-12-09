"""ETL didáctico de ventas diarias para Apache Airflow."""
from __future__ import annotations

import csv
import logging
import os
from collections import defaultdict
from datetime import datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path

try:  # Airflow 3
    from airflow.sdk import DAG, task
except ImportError:  # Airflow 2
    from airflow import DAG
    from airflow.decorators import task


DAG_DIR = Path(__file__).resolve().parent
DATA_DIR = Path("/home/dayana/airflow/data")
INPUT_FILE = DATA_DIR / "ventas_2026-10-26.csv"
OUTPUT_DIR = DATA_DIR / "output"
REQUIRED_COLUMNS = {"venta_id", "fecha", "producto_id", "producto", "cantidad", "precio_unitario"}


with DAG(
    dag_id="etl_ventas_diarias",
    description="Valida ventas CSV y genera resumen diario por producto",
    start_date=datetime(2026, 10, 26),
    schedule=None,
    catchup=False,
    tags=["demostracion", "etl", "ventas"],
) as dag:

    @task
    def verificar_archivo() -> str:
        if not INPUT_FILE.is_file():
            raise FileNotFoundError(f"No se encontró el archivo de entrada: {INPUT_FILE}")
        logging.info("Archivo de entrada encontrado: %s", INPUT_FILE)
        return str(INPUT_FILE)

    @task
    def validar_y_limpiar(input_path: str) -> dict[str, str | int]:
        OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
        valid_path = OUTPUT_DIR / "validas_2026-10-26.csv"
        rejected_path = OUTPUT_DIR / "rechazadas_2026-10-26.csv"
        valid_count = rejected_count = 0

        with open(input_path, newline="", encoding="utf-8-sig") as source:
            reader = csv.DictReader(source)
            if not reader.fieldnames or not REQUIRED_COLUMNS.issubset(reader.fieldnames):
                raise ValueError(f"Faltan columnas obligatorias. Esperadas: {sorted(REQUIRED_COLUMNS)}")
            fields = list(reader.fieldnames) + ["motivo_rechazo"]
            with open(valid_path, "w", newline="", encoding="utf-8") as valid_file, \
                    open(rejected_path, "w", newline="", encoding="utf-8") as rejected_file:
                valid_writer = csv.DictWriter(valid_file, fieldnames=reader.fieldnames)
                rejected_writer = csv.DictWriter(rejected_file, fieldnames=fields)
                valid_writer.writeheader()
                rejected_writer.writeheader()
                for row in reader:
                    reason = ""
                    try:
                        quantity = int(row["cantidad"])
                        price = Decimal(row["precio_unitario"])
                        if not row["venta_id"] or not row["producto_id"] or not row["producto"]:
                            reason = "Falta identificador o nombre del producto"
                        elif quantity <= 0:
                            reason = "La cantidad debe ser mayor que cero"
                        elif price < 0:
                            reason = "El precio no puede ser negativo"
                    except (ValueError, InvalidOperation, TypeError):
                        reason = "Cantidad o precio con formato inválido"
                    if reason:
                        rejected_writer.writerow({**row, "motivo_rechazo": reason})
                        rejected_count += 1
                    else:
                        valid_writer.writerow(row)
                        valid_count += 1

        logging.info("Validación finalizada: %d válidas, %d rechazadas", valid_count, rejected_count)
        return {"valid_path": str(valid_path), "rejected_path": str(rejected_path),
                "valid_count": valid_count, "rejected_count": rejected_count}

    @task
    def resumir_ventas(validation: dict[str, str | int]) -> dict[str, str | int]:
        totals: dict[str, dict[str, Decimal | int]] = defaultdict(lambda: {"unidades": 0, "ingresos": Decimal("0")})
        with open(str(validation["valid_path"]), newline="", encoding="utf-8") as source:
            for row in csv.DictReader(source):
                item = totals[row["producto"]]
                quantity = int(row["cantidad"])
                item["unidades"] = int(item["unidades"]) + quantity
                item["ingresos"] = Decimal(item["ingresos"]) + quantity * Decimal(row["precio_unitario"])

        summary_path = OUTPUT_DIR / "resumen_2026-10-26.csv"
        with open(summary_path, "w", newline="", encoding="utf-8") as target:
            writer = csv.writer(target)
            writer.writerow(["producto", "unidades", "ingresos"])
            for product in sorted(totals):
                writer.writerow([product, totals[product]["unidades"], f"{totals[product]['ingresos']:.2f}"])

        unit_total = sum(int(values["unidades"]) for values in totals.values())
        revenue_total = sum((Decimal(values["ingresos"]) for values in totals.values()), Decimal("0"))
        logging.info("Resumen escrito en %s", summary_path)
        return {"summary_path": str(summary_path), "unit_total": unit_total,
                "revenue_total": f"{revenue_total:.2f}", "valid_count": validation["valid_count"],
                "rejected_count": validation["rejected_count"]}

    @task
    def reportar_resultado(summary: dict[str, str | int]) -> None:
        logging.info("Proceso completo: %s unidades; ingresos=%s; filas válidas=%s; rechazadas=%s",
                     summary["unit_total"], summary["revenue_total"],
                     summary["valid_count"], summary["rejected_count"])
        logging.info("Resumen: %s", summary["summary_path"])
        logging.info("Rechazados: %s", OUTPUT_DIR / "rechazadas_2026-10-26.csv")

    checked = verificar_archivo()
    validated = validar_y_limpiar(checked)
    summarized = resumir_ventas(validated)
    reportar_resultado(summarized)
