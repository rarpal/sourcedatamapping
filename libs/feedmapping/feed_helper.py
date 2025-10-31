import json
import os
import pyspark.sql.types as T


class FeedHelper:
    
    @staticmethod
    def get_schema_mapping_parsed(schemamapping: dict) -> dict:

        schema_mapping_parsed = {
                'source_name': schemamapping.get('source_name'),
                'source_entity': schemamapping.get('source_entity'),
                'schema':schemamapping.get('target_schema'),
                'entity':schemamapping.get('target_entity'),
                'schema_id':schemamapping.get('target_id'),
                "action":schemamapping.get('target_action'),
                'data_format':schemamapping.get('source_format'),
                'quote_character':schemamapping.get('source_text_qualifier', '"'),
                'delimeter':schemamapping.get('source_field_delimiter',','),
                'encoding':schemamapping.get('source_escape_character', '\\'),
                'has_header':schemamapping.get('source_headings_present', True),
                'is_positional':schemamapping.get('source_headings_positional', False),
                'record_path':schemamapping.get('source_record_path'),
                'source_data_location':schemamapping.get('source_data_location'),
                'target_data_location': schemamapping.get('target_data_location'),
                'target_format': schemamapping.get('target_format'),
                'replace_by_predicate': schemamapping.get('replace_by_predicate', False),
                'unmapped_fields': schemamapping.get('unmapped_fields', True)
        }
        
        schema_mapping_parsed['fields'] = [
            {
                'id':x['source']['id'],
                'field_name':x['source'].get('expression') or x['source']['name'],
                'format':x.get('source', {}).get('format', ''),
                'source_field':x['source']['name'],
                'entity_field':x['target']['name'],
                'data_type':x['target']['type'],
                'max_length':x.get('target', {}).get('max_length', 0),
                'decimal_precision':x.get('target', {}).get('decimals', 0),
                'is_merge_field':x['target']['is_key'],
                'is_mandatory_field':x['source']['is_mandatory'],
                'field_order':x['source']['id']
            } for x in schemamapping['fields']
        ]

        return schema_mapping_parsed
    

    @staticmethod
    def get_dataframe_schema_parsed(dataframe_schema :object) -> object:

        sch = dataframe_schema

        return sch
