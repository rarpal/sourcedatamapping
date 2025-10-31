import sys
from pathlib import Path
#import asyncio
from dbt.cli.main import dbtRunner

repo_root = Path.cwd().parents[1]
libs_path = f"{repo_root}/libs"
config_path = f"{repo_root}/config"
metadata_path = f"{repo_root}/metadata"
sys.path.append(libs_path)
sys.path.append(config_path)

from libs.feedmapping.utils import platform

def init_spark_session():

    landing_uri = {
        "apprivo" : "abfss://apprivorep@pnaadlsdsldevdatalake.dfs.core.windows.net/land",
        "pepper" : "abfss://pepper@pnaadlsdsldevdatalake.dfs.core.windows.net/land",
        "genh" : "abfss://genh@pnaadlsdsldevdatalake.dfs.core.windows.net/land",
        "hm_treasury" : "/home/rpali/PalProjects/sourcedatamapping/data/hm_treasury/land"
    }
    env_vars = {
        "ingest_date" : "2025/08/10",
        "target_catalog" : "spark_catalog",
        "source_uri" : landing_uri.get("hm_treasury")
        }
    storage_config = {
        "filePath" : "/home/rpali/PalProjects/sourcedatamapping/code/metadata"
    }

    spark_config = {
        "spark.sql.extensions" : "io.delta.sql.DeltaSparkSessionExtension",
        "spark.sql.catalog.spark_catalog" : "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        "spark.sql.warehouse.dir" : "/home/rpali/PalProjects/sourcedatamapping/data/spark-warehouse",
        "spark.driver.extraJavaOptions" : "-Dderby.system.home=/home/rpali/PalProjects/sourcedatamapping/data/spark-warehouse"
    }

    print("starting my own spark session")
    spk, lgr, cnf = platform.start_spark(app_name="sourcedatamapping", spark_config=spark_config)
    print("started my own spark session")

def run_dbt_model():
    # Initialize the dbtRunner
    dbt = dbtRunner()

    # Define the dbt command to run, for example: `dbt run --models my_model`
    cli_args = ["run", "--select", "stage", "--project-dir", "/home/rpali/PalProjects/sourcedatamapping/code/dbt", "--profiles-dir", "/home/rpali/PalProjects/sourcedatamapping/code/dbt/config"]

    # Use the invoke method to run the command
    #result = await dbt.invoke(cli_args)
    result = dbt.invoke(cli_args)

    # Check the result for success or failure
    if result.success:
        print("DBT command executed successfully.")
    else:
        print("DBT command failed.")

# Run the async function
if __name__ == "__main__":

    # Step 1: Initialize SparkSession
    spark = init_spark_session()

    # Step 2: Run dbt with active SparkSession
    #asyncio.run(run_dbt_model())
    run_dbt_model()