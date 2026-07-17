"""
DAG: dag_ingesta_g103_raw
--------------------------------------------------------------------------------
Ingesta Bronze/Raw de los 5 datasets fuente del proyecto (Grupo 103) a Azure Data
Lake Storage. No aplica transformaciones (arquitectura Raw pura), solo aterriza
los archivos tal cual, particionados por fecha de carga.

Estructura de destino en el datalake (una carpeta por Data Product, sin
duplicar archivos que se comparten entre productos vía Silver/Gold):

    g103/ops_ejecucion_obras/obras/fecha_carga=YYYY-MM-DD/muestra_obr_fin.xlsx
    g103/ops_avances_valorizados/avances_obras/fecha_carga=YYYY-MM-DD/data_avances_fin_completado.xlsx
    g103/ops_portafolio_jerarquia/obras_padre/fecha_carga=YYYY-MM-DD/muestra_obr_padre_fin.xlsx
    g103/fin_control_presupuestal/compromisos/fecha_carga=YYYY-MM-DD/muestra_compr.csv
    g103/cnt_rendimiento_y_deficit/actividades/fecha_carga=YYYY-MM-DD/muestra_act_hasheado_fin.csv

Requisitos previos (igual que en el proyecto parcial):
    - Conexión Airflow "azure_blob_storage" (tipo wasb) ya configurada.
    - Archivos fuente ubicados en dags/data/raw_local/ dentro del volumen montado
      por Docker (el volumen solo expone la carpeta dags/, por eso los datos
      deben vivir ahí y no en una carpeta hermana data/).
    - Variables de Airflow configuradas (Admin > Variables):
        CONTAINER_RAW -> nombre del contenedor en el datalake (ej. "datalake")
        BLOB_PREFIX   -> prefijo de grupo para aislar dentro del storage
                         account compartido (ej. "g103/")
"""

from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.providers.microsoft.azure.hooks.wasb import WasbHook

# ---------------------------------------------------------------------------
# Configuración general
# ---------------------------------------------------------------------------
LOCAL_DATA_DIR = Path("/opt/airflow/dags/data/raw_local")
AZURE_CONN_ID = "azure_blob_storage"

# Un registro por archivo fuente: nombre local, subcarpeta lógica en el
# datalake, y nombre final del blob.
DATASETS = [
    {
        "task_suffix": "obras_maestra",
        "local_filename": "muestra_obr_fin.xlsx",
        "dp_folder": "ops_ejecucion_obras",
        "subfolder": "obras",
    },
    {
        "task_suffix": "avances_diarios",
        "local_filename": "data_avances_fin_completado.xlsx",
        "dp_folder": "ops_avances_valorizados",
        "subfolder": "avances_obras",
    },
    {
        "task_suffix": "jerarquia_portafolio",
        "local_filename": "muestra_obr_padre_fin.xlsx",
        "dp_folder": "ops_portafolio_jerarquia",
        "subfolder": "obras_padre",
    },
    {
        "task_suffix": "compromisos_financieros",
        "local_filename": "muestra_compr.csv",
        "dp_folder": "fin_control_presupuestal",
        "subfolder": "compromisos",
    },
    {
        "task_suffix": "cuadrillas",
        "local_filename": "muestra_act_hasheado_fin.csv",
        "dp_folder": "cnt_rendimiento_y_deficit",
        "subfolder": "actividades",
    },
]

default_args = {
    "owner": "grupo03",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def upload_file_to_datalake(local_filename: str, dp_folder: str, subfolder: str, **context) -> None:
    """
    Sube un archivo local al datalake respetando la jerarquía acordada con el
    equipo: <dp_folder>/<subfolder>/fecha_carga=YYYY-MM-DD/<archivo>.
    El BLOB_PREFIX (ej. "g103/") se antepone a todo para aislar el grupo
    dentro del storage account compartido.
    """
    ds = context["ds"]  # fecha lógica de ejecución, formato YYYY-MM-DD

    container_name = Variable.get("CONTAINER_RAW", default_var="datalake")
    blob_prefix = Variable.get("BLOB_PREFIX", default_var="g103/")

    local_path = LOCAL_DATA_DIR / local_filename
    if not local_path.exists():
        raise FileNotFoundError(
            f"No se encontró el archivo fuente en {local_path}. "
            f"Verifica que esté montado en dags/data/raw_local/."
        )

    blob_name = f"{blob_prefix}{dp_folder}/{subfolder}/fecha_carga={ds}/{local_filename}"

    hook = WasbHook(wasb_conn_id=AZURE_CONN_ID)
    hook.load_file(
        file_path=str(local_path),
        container_name=container_name,
        blob_name=blob_name,
        overwrite=True,
    )

    print(f"Archivo cargado correctamente: {container_name}/{blob_name}")


with DAG(
    dag_id="dag_ingesta_g103_raw",
    default_args=default_args,
    description="Ingesta Bronze/Raw de los 5 datasets del proyecto construccion (Grupo 103)",
    schedule=None,  # ejecución manual; cambiar a un cron si se requiere periodicidad
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["grupo03", "bronze", "raw", "construccion"],
) as dag:

    for dataset in DATASETS:
        PythonOperator(
            task_id=f"ingesta_{dataset['task_suffix']}",
            python_callable=upload_file_to_datalake,
            op_kwargs={
                "local_filename": dataset["local_filename"],
                "dp_folder": dataset["dp_folder"],
                "subfolder": dataset["subfolder"],
            },
        )
