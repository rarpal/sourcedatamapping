from enum import Enum
from typing import Optional, Union
import pyspark.sql.functions as F
import pyspark.sql.types as T

class SchemaField:

    class DataType(Enum):
        string = "string"
        integer = "integer"
        decimal = "decimal"
        datetime = "datetime"
        array = "array"
        boolean = "boolean"

    id: Optional[int]
    field_name: Optional[str]
    format: Optional[str]
    entity_field: str
    data_type: DataType
    max_length: Optional[int]
    decimal_precision: Optional[int]
    delimiter: Optional[str]

    def __init__(self,
                 source_field: str,
                 entity_field: str,
                 id: int = None,
                 field_name: str = None,
                 format: str = None,
                 data_type: str = 'string',
                 max_length: int = None,
                 decimal_precision: int = None,
                 delimeter: str = None,
                 is_merge_field: bool = None,
                 is_mandatory_field: bool = None,
                 field_order: int = None 
                 ):
        self.id = id
        self.field_name = field_name
        self.format = format
        self.source_field = source_field
        self.entity_field = entity_field
        self.data_type = self.DataType(data_type.lower())
        self.max_length = max_length
        self.decimal_precision = decimal_precision if decimal_precision else 2
        self.delimiter = delimeter
        self.is_merge_field = is_merge_field
        self.is_mandatory_field = is_mandatory_field
        self.field_order = field_order

    @property
    def spark_data_type(
        self,
    ) -> Union[T.StringType, T.IntegerType, T.DecimalType, T.TimestampType, T.ArrayType]:

        if self.data_type == self.DataType.string:
            return T.StringType()
        elif self.data_type == self.DataType.integer:
            return T.IntegerType()
        elif self.data_type == self.DataType.decimal:
            return T.DecimalType(38, self.decimal_precision)
        elif self.data_type == self.DataType.datetime:
            return T.TimestampType()
        elif self.data_type == self.DataType.array:
            return T.ArrayType(T.StringType())
        elif self.data_type == self.DataType.boolean:
            return T.BooleanType()
        else:
            raise ValueError(self.data_type)
            
    @property
    def col_name(self):
        # Adding backticks to evaluate expressions to fields instead of integer values.
        return (
            f"`{self.field_name}`" if self.field_name.isdecimal() else self.field_name
        )
    
    @property
    def expr(self):

        if self.spark_data_type == T.TimestampType():
            return F.to_timestamp(F.expr(self.col_name), self.format).alias(
                self.entity_field
            )
        
        if self.spark_data_type == T.ArrayType(T.StringType()):
            if not self.delimiter:
                return F.array(F.expr(self.col_name)).alias(self.entity_field)
            else:
                return F.split(F.expr(self.col_name), self.delimiter).alias(
                    self.entity_field
                )
        else:
            return (
                F.expr(self.col_name)
                .cast(self.spark_data_type)
                .alias(self.entity_field)
            )


class SchemaConfig:

    def __init__(self, schema_json: dict):
        
        fields = schema_json.get('fields', [])
        self.fields = [SchemaField(**field_config) for field_config in fields]
        self.entity = schema_json.get('entity')
        self.mapped_fields = [ col.entity_field for col in self.fields if col.field_name ]
        self.record_path = schema_json.get('record_path')
        self.unmapped_fields = schema_json.get('unmapped_fields')
