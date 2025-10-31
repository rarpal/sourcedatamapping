from pyspark.sql import SparkSession
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T
#from deltalake import DeltaTable # delta without spark
from delta.tables import DeltaTable
from libs.feedmapping.utils.storage import (
    write_parquet,
    write_delta,
    write_partby_delta,
    write_deltatable,
    write_partby_deltatable,
    write_partbyreplace_deltatable,
    write_partby_parquet,
    write_repart_parquet)

class FeedLoadFactory:

    def __init__(self, feed_config):

        self.feed_config = feed_config
        self.logger = self.feed_config.logger
        
        self.feed_formats = {
            "parquet": FeedLoadParquet,
            "delta": FeedLoadDelta,
            "deltatable": FeedLoadDeltaTable
        }

    def create_feed_loader(self):
        feed_load_class = self.feed_formats.get(self.feed_config.schema_mapping['target_format'])
        if feed_load_class:
            return feed_load_class(self.feed_config)
        else:
            raise ValueError("Invalid feed type")

class FeedLoad:
    
    def __init__(self,
                 feed_config
                 ):
        self.feed_config = feed_config
        self.schema_config = feed_config.schema_mapping

    def load(self, spark: SparkSession, data_frame: DataFrame):

        self.write_data(spark, data_frame)


class FeedLoadParquet(FeedLoad):
    
    def write_data(self, spark: SparkSession, data_frame: DataFrame = None):
        
        # Implement
        pass


class FeedLoadDelta(FeedLoad):
    
    def write_data(self, spark: SparkSession, data_frame: DataFrame = None):
        
        load_location = fr"{self.schema_config.get('target_data_location')}/{self.schema_config.get('schema')}/{self.schema_config.get('entity')}"

        try:
            write_partby_delta(spark, data_frame, ['ingest_date'], load_location)
            
        except Exception as e:
            print(e)
            raise


class FeedLoadDeltaTable(FeedLoad):
    
    def write_data(self, spark: SparkSession, data_frame: DataFrame = None):
        
        load_table:str = fr"{self.schema_config.get('schema')}.{self.schema_config.get('entity')}"
        load_table = load_table.format(
            target_catalog=self.feed_config.env_vars.get('target_catalog')
        )
  
        load_action = "append" if self.schema_config.get('action') != "overwrite" else "overwrite"
        # Only APPEND and OVERWRITE are supported, any MERGE requirements should be handled downstream

        #TODO: To make it truly idenpotent, we need to introduce the txnAppId and txnVersion options when writing in APPEND mode. txnAppId can be set to load_table and txnVersion can be ingest_date converted to an integer. However in case where a reload need to be performed, it will need to be manually triggered with a new txnVersion or modified txnAppId like load_table + "_reload"

        try:
            if self.schema_config.get('replace_by_predicate'):
                write_partbyreplace_deltatable(spark, data_frame, ['ingest_date'], [self.feed_config.ingest_date.get('ingest_date')],load_table, load_action)
            else:
                write_partby_deltatable(spark, data_frame, ['ingest_date'], load_table, load_action)            
            
        except Exception as e:
            print(e)
            raise
