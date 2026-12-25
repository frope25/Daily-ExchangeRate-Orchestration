import sys 
from airflow.dag_processing.dagbag import DagBag

bag = DagBag("/opt/airflow/dags")
if bag.import_errors:
    print(bag.import_errors)
    sys.exit(1)
if "kurs" not in bag.dags:
    print("DAG 'kurs' tidak ditemukan")
    sys.exit(1)
if "bmkg" not in bag.dags:
    print("DAG 'bmkg' tidak ditemukan")
    sys.exit(1)

print("DAG OK!")