# dags/development/etl_mongo_to_postgres.py
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.mongo.hooks.mongo import MongoHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import execute_values
import json
from bson import json_util

default_args = {
    'owner': 'edwin.montenegro@emtechnology.ec',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def extract_from_mongo(**context):
    """Extrae datos de MongoDB y los guarda en XCom"""
    # Conexión segura via Airflow Connections
    mongo_hook = MongoHook(conn_id="mongodb_primary")
    client = mongo_hook.get_conn()
    db = client.get_database()
    collection = db['mi_coleccion']

    last_run = context['dag_run'].conf.get('last_run', None) if context['dag_run'].conf else None
    query = {'created_at': {'$gt': last_run}} if last_run else {}

    documents = list(collection.find(query).limit(10000))
    serializable_docs = json.loads(json_util.dumps(documents))

    client.close()
    context['ti'].xcom_push(key='mongo_data', value=serializable_docs)
    return len(serializable_docs)

def transform_data(**context):
    """Transforma los datos extraídos"""
    data = context['ti'].xcom_pull(key='mongo_data', task_ids='extract')

    transformed = []
    for doc in data:
        transformed.append({
            'id': str(doc['_id']),
            'nombre': doc.get('nombre', '').upper(),
            'valor': float(doc.get('monto', 0)),
            'fecha_proceso': datetime.now().isoformat(),
            'fuente': 'mongodb'
        })

    context['ti'].xcom_push(key='transformed_data', value=transformed)
    return len(transformed)

def load_to_postgres(**context):
    """Carga datos transformados a PostgreSQL"""
    data = context['ti'].xcom_pull(key='transformed_data', task_ids='transform')

    # Conexión segura via Airflow Connections
    pg_hook = PostgresHook(postgres_conn_id="postgres_business")
    conn = pg_hook.get_conn()
    cursor = conn.cursor()

    cursor.execute("""
        CREATE TABLE IF NOT EXISTS datos_transformados (
            id TEXT PRIMARY KEY,
            nombre TEXT NOT NULL,
            valor NUMERIC(10,2),
            fecha_proceso TIMESTAMP,
            fuente TEXT
        )
    """)

    insert_query = """
        INSERT INTO datos_transformados (id, nombre, valor, fecha_proceso, fuente)
        VALUES %s
        ON CONFLICT (id) DO UPDATE SET
            nombre = EXCLUDED.nombre,
            valor = EXCLUDED.valor,
            fecha_proceso = EXCLUDED.fecha_proceso,
            fuente = EXCLUDED.fuente
    """

    values = [
        (d['id'], d['nombre'], d['valor'], d['fecha_proceso'], d['fuente'])
        for d in data
    ]

    execute_values(cursor, insert_query, values)
    conn.commit()

    cursor.close()
    conn.close()

    return f"Cargados {len(data)} registros"

with DAG(
    'dev_etl_mongo_to_postgres',
    default_args=default_args,
    description='DEV ETL: MongoDB → Transformación Python → PostgreSQL',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['development', 'etl', 'mongodb', 'postgres'],
) as dag:

    extract_task = PythonOperator(
        task_id='extract',
        python_callable=extract_from_mongo,
    )

    transform_task = PythonOperator(
        task_id='transform',
        python_callable=transform_data,
    )

    load_task = PythonOperator(
        task_id='load',
        python_callable=load_to_postgres,
    )

    extract_task >> transform_task >> load_task
