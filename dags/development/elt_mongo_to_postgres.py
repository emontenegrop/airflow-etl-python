# dags/development/elt_mongo_to_postgres.py
from datetime import datetime
from airflow import DAG
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.operators.python import PythonOperator
from airflow.providers.mongo.hooks.mongo import MongoHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
import json
from bson import json_util

def load_raw_to_postgres(**context):
    """Carga datos crudos desde MongoDB a staging table en PostgreSQL"""
    # Conexión segura via Airflow Connections
    mongo_hook = MongoHook(conn_id="mongodb_primary")
    client = mongo_hook.get_conn()
    db = client.get_database()
    docs = list(db["mi_coleccion"].find().limit(10000))
    client.close()

    raw_data = json.loads(json_util.dumps(docs))

    # Conexión segura via Airflow Connections
    pg_hook = PostgresHook(postgres_conn_id="postgres_business")
    conn = pg_hook.get_conn()
    cursor = conn.cursor()

    cursor.execute("""
        CREATE TABLE IF NOT EXISTS staging_mongo_raw (
            id SERIAL PRIMARY KEY,
            raw_data JSONB,
            ingestion_date TIMESTAMP DEFAULT NOW()
        )
    """)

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
    'dev_elt_mongo_to_postgres',
    start_date=datetime(2024, 1, 1),
    schedule_interval='@hourly',
    catchup=False,
    tags=['development', 'elt', 'mongodb', 'postgres'],
) as dag:

    load_raw = PythonOperator(
        task_id='load_raw_data',
        python_callable=load_raw_to_postgres,
    )

    transform_in_db = PostgresOperator(
        task_id='transform_in_database',
        postgres_conn_id='postgres_business',
        sql="""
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

            DELETE FROM staging_mongo_raw
            WHERE ingestion_date < NOW() - INTERVAL '7 days';
        """
    )

    load_raw >> transform_in_db
