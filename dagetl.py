import csv
import io

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

PAYS = ['FR', 'DE', 'GB', 'ES']

SQL_TABLES = """
CREATE TABLE IF NOT EXISTS dim_pays (
    pays_id SERIAL PRIMARY KEY,
    code VARCHAR(5) UNIQUE NOT NULL
);
CREATE TABLE IF NOT EXISTS dim_mesure (
    mesure_id SERIAL PRIMARY KEY,
    libelle VARCHAR(50) UNIQUE NOT NULL
);
CREATE TABLE IF NOT EXISTS fait_trafic (
    pays_id INT NOT NULL REFERENCES dim_pays,
    mesure_id INT NOT NULL REFERENCES dim_mesure,
    valeur BIGINT NOT NULL,
    PRIMARY KEY (pays_id, mesure_id)
);
INSERT INTO dim_pays (code)
VALUES ('FR'), ('DE'), ('GB'), ('ES'), ('AUTRE')
ON CONFLICT DO NOTHING;
INSERT INTO dim_mesure (libelle)
VALUES ('packet_size')
ON CONFLICT DO NOTHING;
"""

SQL_LOAD = """
DELETE FROM fait_trafic;
{% for pays, total in ti.xcom_pull(task_ids='transform').items() %}
INSERT INTO fait_trafic (pays_id, mesure_id, valeur)
SELECT p.pays_id, m.mesure_id, {{ total }}
FROM dim_pays p, dim_mesure m
WHERE p.code = '{{ pays }}' AND m.libelle = 'packet_size';
{% endfor %}
"""


def transform(ti):
    contenu = ti.xcom_pull(task_ids='extract')
    totaux = {}
    for ligne in csv.DictReader(io.StringIO(contenu)):
        pays = ligne['country']
        if pays not in PAYS:
            pays = 'AUTRE'
        totaux[pays] = totaux.get(pays, 0) + int(ligne['packet_size'])
    print(totaux)
    return totaux


with DAG(dag_id='dagetl'):
    task_extract = HttpOperator(
        task_id='extract',
        endpoint='/trafic.csv',
        method='GET',
        http_conn_id='httpcsv',
        log_response=True,
    )

    task_transform = PythonOperator(
        task_id='transform',
        python_callable=transform,
    )

    task_load = SQLExecuteQueryOperator(
        task_id='load',
        conn_id='dbdwh',
        sql=SQL_TABLES + SQL_LOAD,
    )

    task_extract >> task_transform >> task_load