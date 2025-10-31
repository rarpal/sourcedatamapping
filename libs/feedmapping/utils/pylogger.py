# This is the simplest python logger wrapper for basic functionality

import logging

class pylogger:
    """Pure Python logger wrapper.

    :param name: Logger name (e.g., script/module name or custom tag).
    :param log_level: String representing the log level ('ERROR', 'WARNING', 'INFO', 'DEBUG').
    :param run_id: Optional identifier to include in message prefix.
    """

    def __init__(self, name="dsl_logger", log_level="INFO", run_id=None):
        self.logger = logging.getLogger(name)
        self.set_log_level(log_level)

        # Optional prefix
        self.prefix = f"<{name}>"

        # Only attach handler if not already attached (avoids duplication in notebooks)
        if not self.logger.handlers:
            handler = logging.StreamHandler()
            formatter = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
            handler.setFormatter(formatter)
            self.logger.addHandler(handler)
            self.logger.propagate = False

    def set_log_level(self, log_level):
        log_level = log_level.upper()
        level_map = {
            "ERROR": logging.ERROR,
            "WARNING": logging.WARNING,
            "INFO": logging.INFO,
            "DEBUG": logging.DEBUG,
        }
        level = level_map.get(log_level, logging.INFO)
        self.logger.setLevel(level)

    def error(self, message): self.logger.error(f"{self.prefix} {message}")
    def warning(self, message): self.logger.warning(f"{self.prefix} {message}")
    def info(self, message): self.logger.info(f"{self.prefix} {message}")
    def debug(self, message): self.logger.debug(f"{self.prefix} {message}")