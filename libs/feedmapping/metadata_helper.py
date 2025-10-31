import json
import os
import pyspark.sql.types as T
from azure.storage.blob import BlobServiceClient
import yaml
import io

class MetaDataHelper:
    
    @staticmethod
    def get_schema_mapping_filepath(source_name: str, entity_name: str, storage_config: dict = None) -> dict:

        if storage_config:
            schema_mapping_filepath = os.path.join(storage_config['filePath'], source_name, entity_name, 'mappings.yaml')
        else:
            current_path = os.path.dirname(__file__)
            parent_path = os.path.dirname(current_path)
            grandparent_path = os.path.dirname(parent_path)
            project_path = os.path.dirname(grandparent_path)

            schema_mapping_filepath = os.path.join(grandparent_path, 'metadata', source_name, entity_name, 'mappings.yaml')

        try:
            with open(schema_mapping_filepath, 'r') as file:
                config = yaml.safe_load(file)
                schemamapping = config
        except Exception as e:
            print(f"An unexpected error occurred: {e}")
            schemamapping = None

        return schemamapping
    
    @staticmethod
    def get_dataframe_schema_filepath(source_name: str, entity_name: str, storage_config: dict = None) -> T.StructType:

        if storage_config:
            dataframe_schema_filepath = os.path.join(storage_config['filePath'], source_name, entity_name, 'schemas.json')
        else:
            current_path = os.path.dirname(__file__)
            parent_path = os.path.dirname(current_path)
            grandparent_path = os.path.dirname(parent_path)
            project_path = os.path.dirname(grandparent_path)

            dataframe_schema_filepath = os.path.join(grandparent_path, 'metadata', source_name, entity_name, 'schemas.json')

        with open(dataframe_schema_filepath) as file:
            #sch = json.load(file)
            sch = T.StructType.fromJson(T.json.load(file))

        return sch
    
    @staticmethod
    def get_ingest_date_filepath(source_name: str, entity_name: str, storage_config: dict = None) -> dict:
        
        if storage_config:
            filepath = os.path.join(storage_config['filePath'], source_name, entity_name, 'timestamps_ingestion.json')
        else:
            current_path = os.path.dirname(__file__)
            parent_path = os.path.dirname(current_path)
            grandparent_path = os.path.dirname(parent_path)
            project_path = os.path.dirname(grandparent_path)

            filepath = os.path.join(grandparent_path, 'metadata', source_name, entity_name, 'timestamps_ingestion.json')

        with open(filepath) as file:
            timestamps_ingestion = json.load(file)

        return timestamps_ingestion
    
    @staticmethod
    def get_schema_mapping_adls(source_name: str, entity_name: str, storage_config: dict = None) -> dict:
        
        container_name = "metadata"
        #blob_name = f"{source_name}/{entity_name}/mappings.json"
        blob_name = f"{source_name}/{entity_name}/mappings.yaml"

        connection_string = f"DefaultEndpointsProtocol=https;AccountName={storage_config['account']};AccountKey={storage_config['key']};EndpointSuffix=core.windows.net"
        blob_service_client = BlobServiceClient.from_connection_string(connection_string)

        blob_client = blob_service_client.get_blob_client(container=container_name, blob=blob_name)

        try:
            blob_data = blob_client.download_blob()
            data = blob_data.readall()
            # json_string = data.decode("utf-8")
            # json_data = json.loads(json_string)
            #print(json_data)
            blob_string = data.decode("utf-8")
            yaml_data = yaml.safe_load(io.StringIO(blob_string)) #Use io.StringIO to make it act like a file.
        except Exception as e:
            print(f"Error: {e}")

        #return json_data
        return yaml_data

    @staticmethod
    def get_dataframe_schema_adls(source_name: str, entity_name: str, storage_config: dict = None) -> T.StructType:
        
        container_name = "metadata"
        blob_name = f"{source_name}/{entity_name}/schemas.json"

        connection_string = f"DefaultEndpointsProtocol=https;AccountName={storage_config['account']};AccountKey={storage_config['key']};EndpointSuffix=core.windows.net"
        blob_service_client = BlobServiceClient.from_connection_string(connection_string)

        blob_client = blob_service_client.get_blob_client(container=container_name, blob=blob_name)

        try:
            blob_data = blob_client.download_blob()
            data = blob_data.readall()
            json_string = data.decode("utf-8")
            json_data = json.loads(json_string)
            #print(json_data)
            sch = T.StructType.fromJson(json_data)
        except Exception as e:
            print(f"Error: {e}")

        return sch
    
    @staticmethod
    def get_ingest_date_adls(source_name: str, entity_name: str, storage_config: dict = None) -> dict:
        
        container_name = "metadata"
        blob_name = f"{source_name}/{entity_name}/timestamps_ingestion.json"

        connection_string = f"DefaultEndpointsProtocol=https;AccountName={storage_config['account']};AccountKey={storage_config['key']};EndpointSuffix=core.windows.net"
        blob_service_client = BlobServiceClient.from_connection_string(connection_string)

        blob_client = blob_service_client.get_blob_client(container=container_name, blob=blob_name)

        try:
            blob_data = blob_client.download_blob()
            data = blob_data.readall()
            json_string = data.decode("utf-8")
            json_data = json.loads(json_string)
            #print(json_data)
        except Exception as e:
            print(f"Error: {e}")

        return json_data
    