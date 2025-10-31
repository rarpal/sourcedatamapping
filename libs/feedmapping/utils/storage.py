import os
import json
import builtins
from pyspark.sql import SparkSession, functions as F
from pyspark.sql import DataFrame, types as T

def read_csv(sps: SparkSession, csvpath: str, csvoptions: dict) -> DataFrame:
    
    try:
    
        df_csv = sps.read.csv(csvpath, **csvoptions)

        return df_csv

    except Exception as e:

        return f"TODO: an empty data frame should be returned"


def read_csvfolder(sps: SparkSession, csvfolderpath: str, csvoptions: dict) -> DataFrame:

    try:
    
        file_list = []

        for filename in os.listdir(csvfolderpath):
            if filename.endswith(".csv"):
                file_path = os.path.join(csvfolderpath, filename)
                file_list.append(file_path)

        df_csv = sps.read.csv(file_list, **csvoptions)

        return df_csv
    
    except Exception as e:

        return f"TODO: an empty data frame should be returned"
    
    
def read_csv_schema(sps: SparkSession, csvpath: str) -> T.StructType:
    
    try:

        sch = sps.read.format("csv").option("header", "true").option("inferSchema", "true").load(csvpath).schema

        return sch

    except Exception as e:

            return f"TODO: an empty schema should be returned"
    

def read_json(sps: SparkSession, jsonpath: str, jsonoptions: dict) -> DataFrame:
    
    try:
    
        df_json = sps.read.json(jsonpath, **jsonoptions)

        return df_json

    except Exception as e:

        return f"TODO: an empty data frame should be returned"
    
    
def read_jsonfolder(sps: SparkSession, jsonfolderpath: str, jsonoptions: dict) -> DataFrame:

    try:
    
        file_list = []

        for filename in os.listdir(jsonfolderpath):
            if filename.endswith(".json"):
                file_path = os.path.join(jsonfolderpath, filename)
                file_list.append(file_path)

        df_csv = sps.read.csv(file_list, **jsonoptions)

        return df_csv
    
    except Exception as e:

        return f"TODO: an empty data frame should be returned"
    

def read_parquet(sps: SparkSession, parquetpath: str, pqoptions: dict = None, pqschema: T.StructType = None) -> DataFrame:
    
    try:

        # df_parquet = sps.read.parquet(parquetpath)
        df_parquet = sps.read.format("parquet").options(**pqoptions).schema(pqschema).load(parquetpath)
        
        return df_parquet
    
    except Exception as e:

        return f"TODO: an empty data frame should be returned"
    

def read_parquet_filter(sps: SparkSession, filtercondition: str, parquetpath: str, pqoptions: dict) -> DataFrame:
    
    try:

        #df_parquet = sps.read.options(**pqoptions).parquet(parquetpath).filter(filtercondition)
        df_parquet = sps.read.format("parquet").options(**pqoptions).load(parquetpath).filter(filtercondition)

        return df_parquet
    
    except Exception as e:

        return f"TODO: an empty data frame should be returned"


def read_parquet_schema(sps: SparkSession, parquetpath: str) -> T.StructType:
    
    try:

        sch = sps.read.parquet(parquetpath).schema

        return sch

    except Exception as e:

            return f"TODO: an empty schema should be returned"


def read_deltatable(sps: SparkSession, deltatable: str, dtoptions: dict = None, dtschema: T.StructType = None) -> DataFrame:

    try:

        df_deltatable = sps.read.format("deltatable").options(**dtoptions).schema(dtschema).table(deltatable)

        return df_deltatable
    
    except Exception as e:

        return f"TODO: an empty data frame should be returned"


def read_deltatable_filter(sps: SparkSession, filtercondition: str, deltatable: str, dtoptions: dict = None, dtschema: T.StructType = None) -> DataFrame:

    try:

        df_deltatable = sps.read.format("deltatable").options(**dtoptions).schema(dtschema).table(deltatable).filter(filtercondition)

        return df_deltatable
    
    except Exception as e:

        return f"TODO: an empty data frame should be returned"


def read_deltatable_schema(sps: SparkSession, deltatable: str) -> T.StructType:

    try:

        sch = sps.read.table(deltatable).schema

        return sch
    
    except Exception as e:

        return f"TODO: an empty schema should be returned"
    

def write_repart_parquet(sps: SparkSession, df_parquet: DataFrame, numparts: int, parquetpath: str):
    
    df_parquet.repartition(numparts).write.mode('overwrite').parquet(parquetpath)

def write_partby_parquet(sps: SparkSession, df_parquet: DataFrame, partcols: list, parquetpath: str):
    
    df_parquet.write.partitionBy(*partcols).mode('overwrite').parquet(parquetpath)

def write_parquet(sps: SparkSession, df_parquet: DataFrame, parquetpath: str):

    df_parquet.write.mode('overwrite').parquet(parquetpath)

def write_delta(sps: SparkSession, df_delta: DataFrame, deltapath: str):

    df_delta.write.format('delta').mode('append').save(deltapath)

def write_partby_delta(sps: SparkSession, df_delta: DataFrame, partcols: list, deltapath: str):
    
    df_delta.write.format('delta').partitionBy(*partcols).option("mergeSchema", "true").mode('append').save(deltapath)

def write_deltatable(sps: SparkSession, df_delta: DataFrame, deltatable: str, writemode: str = "append"):

    df_delta.write.format('delta').mode(writemode).saveAsTable(deltatable)

def write_partby_deltatable(sps: SparkSession, df_delta: DataFrame, partcols: list, deltatable: str, writemode: str = "append"):

    df_delta.write.option("mergeSchema","true").format('delta').partitionBy(*partcols).mode(writemode).saveAsTable(deltatable)

def write_partbyreplace_deltatable(sps: SparkSession, df_delta: DataFrame, partcols: list, partvals: list, deltatable: str, writemode: str = "append"):

    predicate = " AND ".join([f"{partcol} = '{partval}'" for partcol, partval in zip(partcols, partvals)])

    df_delta.write.option("mergeSchema","true").format('delta') \
        .partitionBy(*partcols) \
        .mode(writemode) \
        .option("replaceWhere", predicate) \
        .saveAsTable(deltatable)


def create_schema_tojson(schema_path: str, sample_schema: T.StructType):
    #sample_schema = sample_schema_df.schema
    # with open(schema_path) as f:
    #     T.json.dump(sample_schema.jsonValue(), f)
    f = builtins.open(schema_path, 'w')
    T.json.dump(sample_schema.jsonValue(), f)
    f.close()

def get_schema_fromjson(schema_path: str) -> T.StructType:
    with open(schema_path) as f:
        sch = T.StructType.fromJson(T.json.load(f))
    return sch
