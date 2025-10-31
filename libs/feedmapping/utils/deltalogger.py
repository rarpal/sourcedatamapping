import logging
import datetime
from typing import Optional, List, Tuple, Union


class deltalogger:
    """Simple logger with optional Delta table support."""

    def __init__(
        self,
        name: str = "dsl_logger",
        data_source: str = "",
        log_level: str = "INFO",
        run_id: Optional[str] = None,
        delta_table: Optional[str] = None,
        spark_session=None,
    ):
        self.logger = logging.getLogger(name)
        self.data_source = data_source
        self.set_log_level(log_level)
        self.name = name
        self.run_id = run_id
        self.entity = ""
        self.pending_logs: List[Tuple[str, str]] = []  # List of (level, message) tuples

        # self.delta_table = delta_table
        # self.spark = spark_session

        self.delta_table = None
        self.spark = None

        # Set up console logging
        if not self.logger.handlers:
            handler = logging.StreamHandler()
            formatter = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
            handler.setFormatter(formatter)
            self.logger.addHandler(handler)
            self.logger.propagate = False

        # Create Delta table if specified
        if self.delta_table and self.spark:
            self._create_delta_table()

    def _create_delta_table(self):
        """Create Delta table if it doesn't exist."""
        self.spark.sql(
            f"""
            CREATE TABLE IF NOT EXISTS {self.delta_table} (
                data_source STRING,
                entity STRING,
                timestamp TIMESTAMP,
                logger_name STRING,
                run_id STRING,
                level STRING,
                message STRING
            )
            USING DELTA
            PARTITIONED BY (level)
        """
        )

    def set(self, data_source: str, entity: str):
        """Set the data source and entity for subsequent log messages."""
        self.data_source = data_source
        self.entity = entity
        return self

    def _log_to_delta(
        self,
        level: str,
        message: str,
        data_source: Optional[str] = None,
        entity: Optional[str] = None,
    ):
        """Store log entry in memory for later batch writing."""
        if not self.delta_table or not self.spark:
            return

        # Use provided data_source/entity or fall back to instance values
        ds = data_source if data_source is not None else self.data_source
        ent = entity if entity is not None else self.entity

        self.pending_logs.append((level, message, ds, ent))

    def write_logs(self):
        """Write all pending log entries to Delta table."""
        if not self.delta_table or not self.spark or not self.pending_logs:
            return

        log_entries = [
            (ds, ent, datetime.datetime.now(), self.name, self.run_id, level, message)
            for level, message, ds, ent in self.pending_logs
        ]

        columns = [
            "data_source",
            "entity",
            "timestamp",
            "logger_name",
            "run_id",
            "level",
            "message",
        ]
        log_df = self.spark.createDataFrame(log_entries, columns)
        log_df.write.format("delta").mode("append").insertInto(self.delta_table)

        # Clear pending logs after successful write
        self.pending_logs = []

    def set_log_level(self, log_level: str):
        """Set the logging level."""
        level_map = {
            "ERROR": logging.ERROR,
            "WARNING": logging.WARNING,
            "INFO": logging.INFO,
            "DEBUG": logging.DEBUG,
        }
        level = level_map.get(log_level.upper(), logging.INFO)
        self.logger.setLevel(level)

    def _handle_args(self, *args) -> Tuple[str, Optional[str], Optional[str]]:
        """Handle both old style (data_source, entity, message) and new style (message) arguments."""
        if len(args) == 3:
            # Old style: data_source, entity, message
            return args[2], args[0], args[1]
        elif len(args) == 1:
            # New style: message only
            return args[0], None, None
        else:
            raise ValueError(
                "Invalid number of arguments. Use either (message) or (data_source, entity, message)"
            )

    def error(self, *args):
        message, data_source, entity = self._handle_args(*args)
        self.logger.error(f"<{self.name}> {message}")
        self._log_to_delta("ERROR", message, data_source, entity)

    def warning(self, *args):
        message, data_source, entity = self._handle_args(*args)
        self.logger.warning(f"<{self.name}> {message}")
        self._log_to_delta("WARNING", message, data_source, entity)

    def info(self, *args):
        message, data_source, entity = self._handle_args(*args)
        self.logger.info(f"<{self.name}> {message}")
        self._log_to_delta("INFO", message, data_source, entity)

    def debug(self, *args):
        message, data_source, entity = self._handle_args(*args)
        self.logger.debug(f"<{self.name}> {message}")
        self._log_to_delta("DEBUG", message, data_source, entity)
