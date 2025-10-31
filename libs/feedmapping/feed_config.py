import json
import os
from libs.feedmapping.feed_helper import FeedHelper
from libs.feedmapping.metadata_helper import MetaDataHelper
from libs.feedmapping.utils.pylogger import pylogger

class FeedConfig:

    def __init__(self, source_name: str, entity_name: str, storage_config: dict = None, 
                 env_vars=None, logger=None):

        self.source_name = source_name
        self.entity_name = entity_name
        self.storage_config = storage_config
        self.env_vars = env_vars

        if logger is None:
            self.logger = pylogger(log_level='debug', run_id=0)
        else:
            self.logger = logger

        _schema_mapping = MetaDataHelper.get_schema_mapping_filepath(source_name, entity_name, storage_config)
        #_schema_mapping = MetaDataHelper.get_schema_mapping_adls(source_name, entity_name, storage_config)
        self.schema_mapping = FeedHelper.get_schema_mapping_parsed(_schema_mapping)

        _dataframe_schema = MetaDataHelper.get_dataframe_schema_filepath(source_name, entity_name, storage_config)
        #_dataframe_schema = MetaDataHelper.get_dataframe_schema_adls(source_name, entity_name, storage_config)
        self.dataframe_schema = FeedHelper.get_dataframe_schema_parsed(_dataframe_schema)

        if env_vars is not None:
            #self.logger.debug(source_name, entity_name, 'using provided variable ingest_date')
            self.ingest_date = {"ingest_date": env_vars.get("ingest_date")}
        else:
            #self.logger.debug(source_name, entity_name, 'using timestamp_ingestion.json')
            self.ingest_date = MetaDataHelper.get_ingest_date_filepath(source_name, entity_name, storage_config)
            #self.ingest_date = MetaDataHelper.get_ingest_date_adls(source_name, entity_name, storage_config)
