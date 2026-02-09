# dags/elt_mongo_to_postgres.py
from datetime import datetime
from airflow import DAG
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.operators.python import PythonOperator
import json
from bson import json_util
from pymongo import MongoClient
import psycopg2

def load_raw_to_postgres(**context):
    """Carga datos crudos desde MongoDB a staging table en PostgreSQL"""
    # Extraer de MongoDB
    client = MongoClient('mongo', 27017, username='admin', password='admin123', authSource='admin')
    docs = list(client['mi_base']['mi_coleccion'].find().limit(10000))
    client.close()
    
    # Convertir a JSON
    raw_data = json.loads(json_util.dumps(docs))
    
    # Conectar a PostgreSQL
    conn = psycopg2.connect(
        host='postgres',
        dbname='destino_etl',
        user='etl_user',
        password='secure_password'
    )
    cursor = conn.cursor()
    
    # Crear staging table
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS staging_mongo_raw (
            id SERIAL PRIMARY KEY,
            raw_data JSONB,
            ingestion_date TIMESTAMP DEFAULT NOW()
        )
    """)
    
    # Insertar datos crudos
    for doc in raw_data:
        cursor.execute(
            "INSERT INTO staging_mongo_raw (raw_data) VALUES (%s)",
            (json.dumps(doc),)
        )
    
    conn.commit()
    cursor.close()
    conn.close()
    
    return len(raw_data)

with DAG(
    'elt_mongo_to_postgres',
    start_date=datetime(2024, 1, 1),
    schedule_interval='@hourly',
    catchup=False,
    tags=['elt', 'mongodb', 'postgres'],
) as dag:

    load_raw = PythonOperator(
        task_id='load_raw_data',
        python_callable=load_raw_to_postgres,
    )

    transform_in_db = PostgresOperator(
        task_id='transform_in_database',
        postgres_conn_id='postgres_target',
        sql="""
            -- Transformación dentro de PostgreSQL
            INSERT INTO datos_finales (
                documento_id,
                nombre_completo,
                monto_total,
                fecha_registro
            )
            SELECT 
                (raw_data->>'_id')::text as documento_id,
                UPPER(COALESCE(raw_data->>'nombre', '') || ' ' || COALESCE(raw_data->>'apellido', '')) as nombre_completo,
                (raw_data->>'monto')::numeric as monto_total,
                (raw_data->>'fecha')::timestamp as fecha_registro
            FROM staging_mongo_raw
            WHERE ingestion_date > NOW() - INTERVAL '1 hour'
            ON CONFLICT (documento_id) DO UPDATE SET
                nombre_completo = EXCLUDED.nombre_completo,
                monto_total = EXCLUDED.monto_total,
                fecha_registro = EXCLUDED.fecha_registro;
            
            -- Limpiar staging después de procesar
            DELETE FROM staging_mongo_raw 
            WHERE ingestion_date < NOW() - INTERVAL '7 days';
        """
    )

    load_raw >> transform_in_db