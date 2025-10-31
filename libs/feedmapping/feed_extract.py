from pyspark.sql import SparkSession
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T
from libs.feedmapping.feed_config import FeedConfig
from libs.feedmapping.utils.storage import (
    read_json,
    read_csvfolder,read_csv,read_csv_schema,
    read_parquet,read_parquet_schema,
    read_deltatable,read_deltatable_filter,read_deltatable_schema)

class FeedExtractFactory:

    def __init__(self, feed_config):

        self.feed_config = feed_config
        self.logger = self.feed_config.logger

        self.feed_formats = {
            "csv": FeedExtractCSV,
            "json": FeedExtractJson,
            "xml": FeedExtractXML,
            "parquet": FeedExtractParquet,
            "deltatable": FeedExtractDeltaTable
        }

    def create_feed_extractor(self):
        feed_extract_class = self.feed_formats.get(self.feed_config.schema_mapping['data_format'])
        if feed_extract_class:
            return feed_extract_class(self.feed_config.schema_mapping, self.feed_config.dataframe_schema, self.feed_config.ingest_date,self.feed_config.env_vars)
        else:
            raise ValueError("Invalid feed type")

class FeedExtract:
    
    def __init__(self,
                 schema_config: dict, # from feed_config.schema_mapping
                 dataframe_schema: T.StructType, # from feed_config.dataframe_schema
                 ingest_date: dict, # from feed_config.ingest_date
                 env_vars: dict,
                 flatten: bool = True,
                 pivot: bool = False,
                 annotate_meta: bool = True,
                 filter: bool = False
                 ):
        self.schema_config = schema_config
        self.dataframe_schema = dataframe_schema
        self.ingest_date = ingest_date
        self.env_vars = env_vars
        self.run_flatten = flatten
        self.run_pivot = pivot
        self.annotate_meta = annotate_meta
        self.run_filter = filter


    def extract(self, spark: SparkSession, data_frame: DataFrame = None) -> DataFrame:

        if not data_frame:
            try:
                data_frame = self.read_data(spark)
            except Exception as e:
                print(e)
                raise

        if self.annotate_meta:
            data_frame = self.annotate(data_frame)

        if self.run_flatten:
            data_frame = self.flatten(data_frame)

        if self.run_pivot:
            data_frame = self.pivot(data_frame)

        if self.run_filter:
            data_frame = self.filter_dataframe(data_frame)

        return data_frame.cache()
    
    
    def annotate(self, data_frame: DataFrame) -> DataFrame:     

        df = data_frame.withColumn("ingest_date", F.lit(self.ingest_date.get('ingest_date')))

        return df

    
class FeedExtractCSV(FeedExtract):

    def read_data(self, spark) -> DataFrame:

        csvoptions = {
            "schema": self.dataframe_schema,
            "header": self.schema_config.get("has_header")
            #"quote": self.schema_config.get("quote_character"),
            #"encoding": self.schema_config.get("encoding")
        }

        ingestion_location:str = self.schema_config.get('source_data_location')

        ingestion_location = ingestion_location.format(
            source_uri=self.env_vars.get('source_uri'),
            ingest_date=self.env_vars.get('ingest_date'))

        #ingestion_location = fr"{self.schema_config.get('source_data_location')}/{self.schema_config.get('source_name')}/{self.schema_config.get('source_entity')}/{self.ingest_date.get('ingest_date')}"
        #ingestion_location:str = self.schema_config.get('source_data_location')
        #ingestion_location = ingestion_location.format(source=self.schema_config.get('source_name'),entity=self.schema_config.get('source_entity'),ingest_date=self.ingest_date.get('ingest_date'))

        #df = read_csvfolder(spark, ingestion_location, csvoptions)
        df = read_csv(spark, ingestion_location, csvoptions)

        return df
    
    def read_schema(self, spark) -> T.StructType:

        ingestion_location:str = self.schema_config.get('source_data_location')
        # ingestion_location = ingestion_location.format(
        #     source=self.schema_config.get('source_name'),
        #     entity=self.schema_config.get('source_entity'),
        #     ingest_date=self.ingest_date.get('ingest_date'))
        ingestion_location = ingestion_location.format(
            source_uri=self.env_vars.get('source_uri'),
            ingest_date=self.env_vars.get('ingest_date'))

        sch = read_csv_schema(spark, ingestion_location)

        return sch
    
    def flatten(self, data_frame: DataFrame) -> DataFrame:
        
        # Pass through as CSV already flattened
        return data_frame
    
    def pivot(self, data_frame: DataFrame) -> DataFrame:
        
        # Implement CSV pivots here
        return data_frame

    def filter(self, data_frame: DataFrame) -> DataFrame:
        
        # Implement CSV filters here
        return data_frame


class FeedExtractJson(FeedExtract):
    
    def read_data(self, spark) -> DataFrame:
        pass
    
    def flatten(self, data_frame: DataFrame) -> DataFrame:

        # Implement Json flattens here
        
        record_path = self.schema_config['record_path']

        if not record_path:
            return data_frame

        if "as" in record_path:
            explosions = [
                {
                    "path": ex.split(" as ")[0].strip(),
                    "alias": ex.split(" as ")[1].strip(),
                }
                for ex in record_path.split(",")
            ]

            for ex in explosions:
                path = ex["path"]
                alias = ex["alias"]

                try:
                    data_frame.select(F.expr(path))
                except Exception as e:
                    continue

                data_frame = data_frame.withColumn(alias, F.explode_outer(path))

        return data_frame
    
    def pivot(self, data_frame: DataFrame) -> DataFrame:
        
        # Implement Json pivots here
        return data_frame

    def filter(self, data_frame: DataFrame) -> DataFrame:
        
        # Implement Json filters here
        return data_frame

    
class FeedExtractXML(FeedExtract):
    
    def read_data(self, spark) -> DataFrame:
        pass
    
    def flatten(self, data_frame: DataFrame) -> DataFrame:

        # Implement XML flattens here
        return data_frame
    
    def pivot(self, data_frame: DataFrame) -> DataFrame:
        
        # Implement XML pivots here
        return data_frame

    def filter(self, data_frame: DataFrame) -> DataFrame:
        
        # Implement XML filters here
        return data_frame
    

class FeedExtractParquet(FeedExtract):
    
    def read_data(self, spark) -> DataFrame:
        
        pqoptions = {
        }

        ingestion_location:str = self.schema_config.get('source_data_location')

        ingestion_location = ingestion_location.format(
            source_uri=self.env_vars.get('source_uri'),
            ingest_date=self.env_vars.get('ingest_date'))

        df = read_parquet(spark, ingestion_location, pqoptions, self.dataframe_schema)

        return df
    
    def read_schema(self, spark) -> T.StructType:

        ingestion_location:str = self.schema_config.get('source_data_location')

        ingestion_location = ingestion_location.format(
            source_uri=self.env_vars.get('source_uri'),
            ingest_date=self.env_vars.get('ingest_date'))

        sch = read_parquet_schema(spark, ingestion_location)

        return sch
    
    def flatten(self, data_frame: DataFrame) -> DataFrame:

        # Implement XML flattens here
        return data_frame
    
    def pivot(self, data_frame: DataFrame) -> DataFrame:
        
        # Implement XML pivots here
        return data_frame

    def filter(self, data_frame: DataFrame) -> DataFrame:
        
        # Implement XML filters here
        return data_frame


class FeedExtractDeltaTable(FeedExtract):
    
    def read_data(self, spark) -> DataFrame:
        
        dtoptions = {
        }

        ingestion_location:str = self.schema_config.get('source_data_location')

        ingestion_location = ingestion_location.format(
            source_catalog=self.env_vars.get('source_catalog'))
        
        filtercondition = f"ingest_date=='{self.env_vars.get('ingest_date')}'"

        #df = read_deltatable(spark, ingestion_location, dtoptions, self.dataframe_schema)
        df = read_deltatable_filter(spark, filtercondition, ingestion_location, dtoptions, self.dataframe_schema)

        return df
    
    def read_schema(self, spark) -> T.StructType:

        ingestion_location:str = self.schema_config.get('source_data_location')

        ingestion_location = ingestion_location.format(
            source_catalog=self.env_vars.get('source_catalog'),
            ingest_date=self.env_vars.get('ingest_date'))

        sch = read_deltatable_schema(spark, ingestion_location)

        return sch
    
    def flatten(self, data_frame: DataFrame) -> DataFrame:

        # Implement XML flattens here
        return data_frame
    
    def pivot(self, data_frame: DataFrame) -> DataFrame:
        
        # Implement XML pivots here
        return data_frame

    def filter(self, data_frame: DataFrame) -> DataFrame:
        
        # Implement XML filters here
        return data_frame
        