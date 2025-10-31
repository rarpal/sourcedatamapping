import sys
from pathlib import Path
import pendulum
import time
#from airflow.models.dag import DAG
from airflow.sdk import DAG
#from airflow.operators.python import PythonOperator
from airflow.providers.standard.operators.python import PythonOperator

## To run spark-sql locally ##
# spark-sql --packages io.delta:delta-spark_2.12:3.3.0 

repo_root = Path.cwd().parents[1]
libs_path = f"{repo_root}/libs"
config_path = f"{repo_root}/config"
metadata_path = f"{repo_root}/metadata"
sys.path.append(libs_path)
sys.path.append(config_path)

from libs.feedprocessing.orchestration import process_entity

SOURCES_TO_PROCESS = [
    {"source_name": "hm_treasury", "entities_to_process": ["counterparty"]}
    ]

for source in SOURCES_TO_PROCESS:
    dag_id = f"process_dag_{source["source_name"]}"
    with DAG(
        dag_id="L1_standardised",
        start_date=pendulum.datetime(2025,1,1,tz="UTC"),
        schedule=None,
        catchup=False,
        tags=["L1"],
    ) as dag:
        processing_tasks = [
            PythonOperator(
                task_id=f"process_{entity_name}_entity",
                python_callable=process_entity,
                op_kwargs={"source_name": source["source_name"],
                        "entity_name": entity_name,
                        "ingest_date": "2025/08/10"},
            )
            for entity_name in source["entities_to_process"]
        ]

    
start_task = PythonOperator(
    task_id="start_processing",
    python_callable=lambda: print("Starting parallel processing...")
)

end_task = PythonOperator(
        task_id="end_processing",
        python_callable=lambda: print("Finished all parallel tasks.")
)

start_task >> processing_tasks >> end_task

# for source in SOURCES_TO_PROCESS:
#     print(f"processing source {source["source_name"]}")

#     for entity_name in source["entities_to_process"]:
#         op_kwargs={"source_name": source["source_name"],
#                         "entity_name": entity_name,
#                         "ingest_date": "2025/08/10"}
#         r = process_entity(**op_kwargs)
#         print(r)
