# dags/etl_mongo_to_postgres.py
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from pymongo import MongoClient
from psycopg2.extras import execute_values
import psycopg2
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
    client = MongoClient(
        host='mongo',
        port=27017,
        username='admin',
        password='admin123',
        authSource='admin'
    )
    
    db = client['mi_base']
    collection = db['mi_coleccion']
    
    # Extraer últimos registros (ejemplo con timestamp)
    last_run = context['dag_run'].conf.get('last_run', None) if context['dag_run'].conf else None
    query = {'created_at': {'$gt': last_run}} if last_run else {}
    
    documents = list(collection.find(query).limit(10000))
    
    # Convertir BSON a JSON serializable
    serializable_docs = json.loads(json_util.dumps(documents))
    
    client.close()
    context['ti'].xcom_push(key='mongo_data', value=serializable_docs)
    return len(serializable_docs)

def transform_data(**context):
    """Transforma los datos extraídos"""
    data = context['ti'].xcom_pull(key='mongo_data', task_ids='extract')
    
    transformed = []
    for doc in data:
        # Ejemplo de transformación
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
    
    conn = psycopg2.connect(
        host='postgres',
        port=5432,
        dbname='destino_etl',
        user='etl_user',
        password='secure_password'
    )
    cursor = conn.cursor()
    
    # Crear tabla si no existe
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS datos_transformados (
            id TEXT PRIMARY KEY,
            nombre TEXT NOT NULL,
            valor NUMERIC(10,2),
            fecha_proceso TIMESTAMP,
            fuente TEXT
        )
    """)
    
    # Insertar datos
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
    'etl_mongo_to_postgres',
    default_args=default_args,
    description='ETL: MongoDB → Transformación Python → PostgreSQL',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['etl', 'mongodb', 'postgres'],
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