from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import pandas as pd
import numpy as np
import os

# --- Configuración y Variables ---
DAG_ID = 'air_quality_etl_v1'
DEFAULT_ARGS = {
    'owner': 'airflow',
    'start_date': datetime(2023, 1, 1),
    # Error Handling: 3 reintentos en caso de fallo
    'retries': 3, 
    'retry_delay': timedelta(minutes=5),
    # Failure Notifications (desactivado por defecto, puedes activarlo si configuras SMTP)
    'email_on_failure': False, 
    'email': ['data_team@example.com'], 
}
# Define las rutas de los archivos dentro del entorno Airflow/Docker
# Usamos 'os.path.join(os.environ.get('AIRFLOW_HOME', '/opt/airflow'), 'dags', ...)' 
# para asegurar que Airflow encuentre los archivos en el volumen montado.
AIRFLOW_HOME = os.environ.get('AIRFLOW_HOME', '/opt/airflow')
DAGS_FOLDER = os.path.join(AIRFLOW_HOME, 'dags')
RAW_FILE_PATH = os.path.join(DAGS_FOLDER, 'raw_air_quality_data.csv')
CLEAN_FILE_PATH = os.path.join(DAGS_FOLDER, 'clean_transformed_data.parquet')
FINAL_OUTPUT_PATH = os.path.join(DAGS_FOLDER, 'final_air_quality_metrics.csv')

# --- 1. Tarea de EXTRACT ---
def extract_data(**kwargs):
    """
    Simula la descarga de datos leyendo el CSV crudo.
    """
    print(f"Iniciando extracción. Buscando archivo crudo en: {RAW_FILE_PATH}")
    
    # Error Handling: Usar try/except para manejar fallos de lectura/existencia
    try:
        if not os.path.exists(RAW_FILE_PATH):
             # Si el archivo no existe en el contenedor/ambiente de Airflow
             raise FileNotFoundError(f"El archivo crudo NO fue encontrado en {RAW_FILE_PATH}. Asegúrate de que existe en la carpeta 'dags'.")
        
        # Simula la lectura del archivo para verificar su existencia y tamaño
        df_check = pd.read_csv(RAW_FILE_PATH)
        print(f"✅ Extracción exitosa. {len(df_check)} filas leídas.")
        
    except Exception as e:
        print(f"❌ Error crítico durante la extracción: {e}")
        # Re-lanza el error para que Airflow marque la tarea como fallida
        raise

# --- 2. Tarea de TRANSFORM ---
def transform_data(**kwargs):
    """
    Realiza limpieza (nulos, duplicados) y transformación (agregación).
    Incluye optimización de escalabilidad (chunks y Parquet).
    """
    print("Iniciando tarea de Transformación...")
    
    chunks = []
    # Scaling Consideration: Procesamiento por chunks (leemos de 10k en 10k filas)
    try:
        # Asegúrate de que el CSV crudo existe antes de intentar leerlo
        if not os.path.exists(RAW_FILE_PATH):
            raise FileNotFoundError(f"El archivo crudo no existe para la transformación: {RAW_FILE_PATH}")
            
        for chunk in pd.read_csv(RAW_FILE_PATH, chunksize=10000, parse_dates=['timestamp']):
            
            # Limpieza 1: Manejo de valores perdidos (PM2_5)
            # Rellenar los nulos con la media de ese chunk
            chunk['PM2_5'].fillna(chunk['PM2_5'].mean(), inplace=True)
            
            # Limpieza 2: Unificación de formatos (station_id a mayúsculas)
            chunk['station_id'] = chunk['station_id'].str.upper()
            
            # Creación de Features: Extracción de la fecha y hora
            chunk['date'] = chunk['timestamp'].dt.date
            chunk['hour'] = chunk['timestamp'].dt.hour

            # Agregación: Calcular el promedio horario de PM2.5 por estación
            aggregated = chunk.groupby(['station_id', 'date', 'hour'])['PM2_5'].mean().reset_index()
            aggregated.rename(columns={'PM2_5': 'avg_pm25_hourly'}, inplace=True)
            
            chunks.append(aggregated)

        # Concatenar todos los chunks y eliminar duplicados (Limpieza 3)
        final_df = pd.concat(chunks).drop_duplicates()
        
        # Scaling Consideration: Guardar el resultado transformado en formato Parquet
        # Parquet es mucho más eficiente que CSV.
        final_df.to_parquet(CLEAN_FILE_PATH, index=False)
        
        print(f"✅ Transformación exitosa. Datos limpios guardados en: {CLEAN_FILE_PATH}")

    except Exception as e:
        print(f"❌ Error en la transformación de datos: {e}")
        raise


# --- 3. Tarea de LOAD ---
def load_data(**kwargs):
    """
    Carga el dataset limpio y transformado a un archivo CSV final (para el dashboard).
    """
    print("Iniciando tarea de Carga (Load)...")
    
    try:
        # Cargar los datos desde el archivo Parquet optimizado
        clean_data = pd.read_parquet(CLEAN_FILE_PATH)
        
        # Load: Guardar el dataset limpio y transformado en un CSV final
        # Este es el archivo que se conectará al dashboard.
        clean_data.to_csv(FINAL_OUTPUT_PATH, index=False)
        
        print(f"✅ Carga exitosa. Dataset final listo para el Dashboard en: {FINAL_OUTPUT_PATH}")
        print(clean_data.head())
        
    except Exception as e:
        print(f"❌ Error en la carga de datos: {e}")
        raise

# --- Definición del DAG ---
with DAG(
    dag_id=DAG_ID,
    default_args=DEFAULT_ARGS,
    # Scheduling: Intervalo de programación Diario
    schedule='@daily',
    catchup=False,
    tags=['etl', 'air_quality']
) as dag:
    
    # Definición de las tareas
    task_extract = PythonOperator(
        task_id='extract_air_data',
        python_callable=extract_data,
        dag=dag,
    )

    task_transform = PythonOperator(
        task_id='clean_and_aggregate',
        python_callable=transform_data,
        dag=dag,
    )

    task_load = PythonOperator(
        task_id='load_to_dashboard_source',
        python_callable=load_data,
        dag=dag,
    )

    # Definición del Flujo (las dependencias)
    # Extract -> Transform -> Load
    task_extract >> task_transform >> task_load