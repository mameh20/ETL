import csv
import io

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow import DAG

PAYS = ['FR', 'DE', 'GB', 'ES']


def process_xcom(task_instance):
    contenu = task_instance.xcom_pull(task_ids='extract')
    totaux = {}
    for ligne in csv.DictReader(io.StringIO(contenu)):
        pays = ligne['country']
        if pays not in PAYS:
            pays = 'AUTRE'
        totaux[pays] = totaux.get(pays, 0) + int(ligne['packet_size'])
    print(totaux)

    requetes = ''
    for pays, total in totaux.items():
        requetes += (
            "INSERT INTO fait_trafic (pays_id, mesure_id, valeur) "
            f"SELECT p.pays_id, m.mesure_id, {total} "
            "FROM dim_pays p, dim_mesure m "
            f"WHERE p.code = '{pays}' AND m.libelle = 'packet_size';\n"
        )
    return requetes


with DAG(
    dag_id='dagetl',
    catchup=False,
) as dag:
    extract = HttpOperator(
        task_id='extract',
        endpoint='/trafic.csv',
        method='GET',
        http_conn_id='httpcsv',
        log_response=True,
    )

    transform = PythonOperator(
        task_id='transform',
        python_callable=process_xcom,
    )

    load = SQLExecuteQueryOperator(
        task_id='load',
        sql="""
            CREATE TABLE IF NOT EXISTS dim_pays (
            pays_id SERIAL PRIMARY KEY,
            code VARCHAR(5) UNIQUE NOT NULL);

            CREATE TABLE IF NOT EXISTS dim_mesure (
            mesure_id SERIAL PRIMARY KEY,
            libelle VARCHAR(50) UNIQUE NOT NULL);

            CREATE TABLE IF NOT EXISTS fait_trafic (
            pays_id INT NOT NULL REFERENCES dim_pays,
            mesure_id INT NOT NULL REFERENCES dim_mesure,
            valeur BIGINT NOT NULL,
            PRIMARY KEY (pays_id, mesure_id));

            INSERT INTO dim_pays (code)
            VALUES ('FR'), ('DE'), ('GB'), ('ES'), ('AUTRE')
            ON CONFLICT DO NOTHING;

            INSERT INTO dim_mesure (libelle)
            VALUES ('packet_size')
            ON CONFLICT DO NOTHING;

            DELETE FROM fait_trafic;

            {{ task_instance.xcom_pull(task_ids='transform') }}
          """,
        conn_id='dbdwh',
    )

    extract >> transform >> load
   
   
   
   
   
    # airflow"admin": "TtFvBbTqaZFNKABf"}