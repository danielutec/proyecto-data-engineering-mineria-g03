"""
DAG: dag_ingesta_meteorologia_raw
Proyecto Integrador - Ingeniería de Datos (UTEC Posgrado)
Grupo 03 - Automatización de data meteorológica para proyecto minero

Objetivo
--------
Mover los archivos Excel de las estaciones meteorológicas (EM_01, EM_02, EM_03)
desde una carpeta local (servidor simulado) hacia el contenedor Raw de
Azure Data Lake, conservando los datos exactamente como fueron recibidos.

Conexión de Airflow requerida (Admin -> Connections)
----------------------------------------------------
    Connection Id   : azure_blob_storage
    Connection Type : wasb  (Azure Blob Storage)
    Extra (JSON)    : {"connection_string": "<connection_string_de_UTEC>"}

"""

from __future__ import annotations

import os
import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.exceptions import AirflowFailException, AirflowException
from airflow.providers.microsoft.azure.hooks.wasb import WasbHook

log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Configuración (parametrizable por variables de entorno)
# ---------------------------------------------------------------------------
WASB_CONN_ID = "azure_blob_storage"

# Contenedor destino en Azure Data Lake. Verificar que exista en la cuenta.
CONTAINER_RAW = Variable.get("AZURE_RAW_CONTAINER", default_var="raw")

# Carpeta local que actúa como "servidor simulado".
# Por defecto vive dentro de dags/ para que el contenedor de Airflow la vea
# sin tener que modificar el docker-compose.
LOCAL_DIR = os.environ.get("RAW_LOCAL_DIR", "/opt/airflow/dags/data/raw_local")

# Prefijo lógico dentro del contenedor. En una cuenta COMPARTIDA conviene
# anteponer el grupo, p. ej. "grupo03/meteorologia".
from airflow.models import Variable
BLOB_PREFIX = Variable.get("RAW_BLOB_PREFIX", default_var="meteorologia")
# Estaciones a ingerir -> archivo esperado en LOCAL_DIR
ESTACIONES = {
    "EM_01": "EM_01.xlsx",
    "EM_02": "EM_02.xlsx",
    "EM_03": "EM_03.xlsx",
}

# Un .xlsx es internamente un ZIP: estos bytes mágicos validan que el archivo
# sea legible como Excel, sin necesidad de cargarlo en memoria (son archivos
# grandes: >100k filas). Evita agregar dependencias pesadas.
XLSX_MAGIC = b"PK\x03\x04"

default_args = {
    "owner": "data_engineering_team",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "depends_on_past": False,
}


# ---------------------------------------------------------------------------
# Funciones de tareas
# ---------------------------------------------------------------------------
def validar_archivos(**context):
    """Valida existencia, extensión, tamaño y formato de cada archivo.

    Un fallo de validación es un error de DATOS (no transitorio), por eso se
    levanta AirflowFailException: detiene el DAG sin gastar reintentos.
    """
    errores = []
    for estacion, fname in ESTACIONES.items():
        ruta = os.path.join(LOCAL_DIR, fname)

        if not os.path.exists(ruta):
            errores.append(f"[{estacion}] Archivo inexistente: {ruta}")
            continue
        if not fname.lower().endswith(".xlsx"):
            errores.append(f"[{estacion}] Extensión inválida: {fname}")
            continue
        if os.path.getsize(ruta) == 0:
            errores.append(f"[{estacion}] Archivo vacío: {fname}")
            continue
        with open(ruta, "rb") as fh:
            if fh.read(4) != XLSX_MAGIC:
                errores.append(f"[{estacion}] Formato inválido (no es xlsx): {fname}")
                continue

        size_mb = os.path.getsize(ruta) / (1024 * 1024)
        log.info("[%s] OK -> %s (%.2f MB)", estacion, fname, size_mb)

    if errores:
        raise AirflowFailException("Validación fallida:\n" + "\n".join(errores))

    log.info("Validación completa: %d archivos correctos.", len(ESTACIONES))


def construir_rutas_raw(**context):
    """Construye las rutas destino particionadas por estación y fecha de carga.

    Estructura: <prefix>/estacion=EM_XX/fecha_carga=YYYY-MM-DD/EM_XX.xlsx
    Las rutas se publican por XCom para las tareas de carga.
    """
    ds = context["ds"]  # fecha de ejecución (YYYY-MM-DD)
    rutas = {}
    for estacion, fname in ESTACIONES.items():
        blob = f"{BLOB_PREFIX}/estacion={estacion}/fecha_carga={ds}/{fname}"
        rutas[estacion] = blob
        log.info("[%s] destino -> %s/%s", estacion, CONTAINER_RAW, blob)

    context["ti"].xcom_push(key="rutas_raw", value=rutas)


def cargar_estacion(estacion: str, **context):
    """Sube el archivo de una estación al contenedor Raw de Azure.

    Errores de conexión/permisos se relanzan para que actúen los reintentos
    del DAG (retries=2, retry_delay=5min).
    """
    rutas = context["ti"].xcom_pull(key="rutas_raw", task_ids="create_raw_paths")
    blob = rutas[estacion]
    local_path = os.path.join(LOCAL_DIR, ESTACIONES[estacion])

    try:
        hook = WasbHook(wasb_conn_id=WASB_CONN_ID)
        hook.load_file(
            file_path=local_path,
            container_name=CONTAINER_RAW,
            blob_name=blob,
            overwrite=True,
        )
    except Exception as exc:
        log.error("[%s] Error al subir a Azure: %s", estacion, exc)
        raise AirflowException(f"Fallo de carga [{estacion}]: {exc}") from exc

    log.info("[%s] Subido correctamente -> %s/%s", estacion, CONTAINER_RAW, blob)


# ---------------------------------------------------------------------------
# Definición del DAG
# ---------------------------------------------------------------------------
with DAG(
    dag_id="dag_ingesta_meteorologia_raw",
    description="Ingesta de data meteorológica (EM_01/02/03) hacia Azure Data Lake Raw",
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule="@daily",   # En Airflow <2.4 usar: schedule_interval="@daily"
    catchup=False,
    tags=["meteorologia", "raw", "ingesta", "grupo03"],
) as dag:

    start = EmptyOperator(task_id="start")

    validate_files = PythonOperator(
        task_id="validate_files",
        python_callable=validar_archivos,
    )

    create_raw_paths = PythonOperator(
        task_id="create_raw_paths",
        python_callable=construir_rutas_raw,
    )

    cargas = []
    for estacion in ESTACIONES:
        cargas.append(
            PythonOperator(
                task_id=f"upload_{estacion.lower()}",
                python_callable=cargar_estacion,
                op_kwargs={"estacion": estacion},
            )
        )

    end = EmptyOperator(task_id="end")

    start >> validate_files >> create_raw_paths >> cargas >> end
