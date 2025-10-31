import os
import sys
import yaml
import json
import sys
from pathlib import Path
from datetime import datetime, timedelta
from pyspark.sql.functions import *
from pyspark.sql.utils import AnalysisException

from libs.feedmapping import feed_config, feed
from libs.feedmapping.utils import platform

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

spk, lgr, cnf = platform.start_spark(app_name="sourcedatamapping", spark_config=spark_config)

def process_entity(source_name, entity_name, ingest_date):
    """Process a single entity using its metadata configuration."""
    #logger.info(data_source, entity_name, f"Processing entity: {entity_name}")
    
    #try:
    # Load detailed entity metadata
    #logger.debug(data_source, entity_name,f"source_name={source_name}, entity_name={entity_name}, ingest_date={ingest_date}")

    _feed_config = feed_config.FeedConfig(source_name=source_name, entity_name=entity_name, env_vars=env_vars, storage_config=storage_config)
    _feed = feed.Feed(_feed_config)

    #logger.debug(data_source, entity_name,f"ingest_date is {_feed_config.ingest_date}")
    
    # Read the source data
    #logger.info(data_source, entity_name,f"Reading data for entity: {entity_name}")
    
    dataframe_landed = _feed.extract_feed(spk)
    # Log record count
    record_count = dataframe_landed.count()
    #logger.info(data_source, entity_name,f"Read {record_count} records for entity: {entity_name}")

    # Apply standard transformation
    val_dict = _feed.validate_schema(spk)
    #logger.info(data_source, entity_name,f"Schema validations for {entity_name} : {json.dumps(val_dict)}")
    
    #logger.info(data_source, entity_name,f"Applying transformations for entity: {entity_name}")
    dataframe_conformed = _feed.map_data_feed(dataframe_landed)
    
    # Write to delta
    #logger.info(data_source, entity_name,f"Writing data for entity: {entity_name}")
    _feed.load_feed(spk, dataframe_conformed)
    
    #logger.info(data_source, entity_name,f"Completed processing entity: {entity_name}")

    # return {
    #     "data_source": source_name,
    #     "entity": entity_name,
    #     "status": "success",
    #     "validation": val_dict,
    #     "timestamp": datetime.now().isoformat()
    # }
#except Exception as e:
    #logger.error(data_source, entity_name,f"Failed to process entity {entity_name}")
    # return {
    #     "data_source": source_name,
    #     "entity": entity_name,
    #     "status": "failure",
    #     "exception": str(e), #.split('\n')[0],
    #     "timestamp": datetime.now().isoformat()
    # }
    #print(e)