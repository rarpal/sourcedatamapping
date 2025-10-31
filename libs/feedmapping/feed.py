from pyspark.sql import SparkSession
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window as W
from typing import List
from libs.feedmapping.feed_schema import SchemaConfig
from libs.feedmapping.feed_extract import FeedExtractFactory
from libs.feedmapping.feed_extract import FeedExtract
from libs.feedmapping.feed_load import FeedLoadFactory
from libs.feedmapping.feed_load import FeedLoad

class Feed:

    def __init__(self, feed_config):

        self.feed_config = feed_config
        self.logger = self.feed_config.logger


    def extract_feed(self, spark: SparkSession) -> DataFrame:

        feed_extract_factory = FeedExtractFactory(self.feed_config) # passed to schema_config
        feed_extractor: FeedExtract = feed_extract_factory.create_feed_extractor()

        df_feed = feed_extractor.extract(spark)
        
        return df_feed


    def validate_schema(self, spark: SparkSession) -> dict:
        
        feed_extract_factory = FeedExtractFactory(self.feed_config) # passed to schema_config
        feed_extractor: FeedExtract = feed_extract_factory.create_feed_extractor()

        sch_raw = feed_extractor.read_schema(spark)
        sch_md = self.feed_config.dataframe_schema

        sch_raw_fields = {field.name: field.dataType.simpleString() for field in sch_raw}
        sch_md_fields = {field.name: field.dataType.simpleString() for field in sch_md}

        added_in_sch_raw = [
            name for name in sch_raw_fields if name not in sch_md_fields
        ]
        removed_from_sch_raw = [
            name for name in sch_md_fields if name not in sch_raw_fields
        ]
        type_mismatches = [
            name
            for name in sch_md_fields
            if name in sch_raw_fields and sch_md_fields[name] != sch_raw_fields[name]
        ]

        differences = {
            "additions": added_in_sch_raw,
            "omissions": removed_from_sch_raw,
            "variations": type_mismatches,
        }

        return differences

        
    def map_data_feed(self, df: DataFrame) -> DataFrame:

        schema_config = SchemaConfig(self.feed_config.schema_mapping)
        df_mapped = self.map_entity(df, schema_config)

        return df_mapped
    
    def custom_mapping(self, data_source: str, df: DataFrame) -> DataFrame:
        
        from custom_mapping_fns.custom_mapping import CustomMapping
        custom_mapping = CustomMapping(data_source)
        df_mapped = custom_mapping.custom_mapping(df)
    

    def map_entity(self, df: DataFrame, schema_config: SchemaConfig):
        
        mapping_expresion = self.get_mapping_expresion(
            df.columns, schema_config
        )
        
        df_mapped = df.select(mapping_expresion).na.drop(how="all")

        if not df_mapped:
            raise ValueError("No valid mapping")

        df_mapped = self.validate_mandatory_columns(df_mapped, schema_config)
        
        df_mapped = self.annotate(df_mapped)

        df_mapped = self.validate_unique_rows(df_mapped, schema_config)

        return df_mapped
    

    def validate_mandatory_columns(self, df: DataFrame, schema_config: SchemaConfig):

        mandatory_cols = [
            c for c in df.columns
            if any(d.entity_field == c and d.is_mandatory_field for d in schema_config.fields)
        ]

        null_check_exprs = [
            F.when(F.col(mc).isNull(), F.lit(mc)).otherwise(F.lit(None)) for mc in mandatory_cols
        ]

        df_val = df.withColumn(
            "val_mandatory_null_columns",
            F.array_distinct(F.array_except(F.array(*null_check_exprs), F.array(F.lit(None))))
        )

        return df_val
    

    def validate_unique_rows(self, df: DataFrame, schema_config: SchemaConfig):

        merge_cols = ["ingest_date"]
        merge_cols.extend(
            c for c in df.columns
            if any(d.entity_field == c and d.is_merge_field for d in schema_config.fields)
        )

        if len(merge_cols) > 1:
            ws = W.partitionBy(merge_cols).orderBy(F.col("load_timestamp"))
            df_val = df.withColumn(
                "val_rno",
                F.row_number().over(ws)
            )
        else:
            df_val = df.withColumn(
                "val_rno",
                F.lit(1)
            )

        return df_val
    

    def get_mapping_expresion(self, df_cols: List, schema_config: SchemaConfig):

        columns = []

        for col in schema_config.fields:
            
            if not col.field_name:
                data_type = (
                    T.ArrayType(T.StringType())
                    if col.spark_data_type == T.ArrayType(T.StringType())
                    else col.spark_data_type
                )
                columns.append(F.lit(None).cast(data_type).alias(col.entity_field))
                continue

            columns.append(col.expr)

        if schema_config.unmapped_fields:
            columns.extend(
                col for col in df_cols if not any(col == mcol.source_field for mcol in schema_config.fields)          
            )
        
        return columns
    

    def annotate(self, data_frame: DataFrame) -> DataFrame:     
         
        df = data_frame. \
            withColumn("ingest_source", F.lit(self.feed_config.source_name)). \
            withColumn("ingest_entity", F.lit(self.feed_config.entity_name)). \
            withColumn("ingest_date", F.lit(self.feed_config.ingest_date.get('ingest_date'))). \
            withColumn("load_timestamp", F.current_timestamp())
        
        return df
    

    def load_feed(self, spark: SparkSession, data_frame: DataFrame):

        feed_load_factory = FeedLoadFactory(self.feed_config) # passed to schema_config
        feed_loader: FeedLoad = feed_load_factory.create_feed_loader()

        feed_loader.load(spark, data_frame)
