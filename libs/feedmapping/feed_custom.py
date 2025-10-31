"""
Registry of data source transformation functions.
This module provides centralized access to all custom transform implementations.
"""
import sys
from pathlib import Path
libs = Path.cwd().parents[0]
sys.path.append(f"{libs}/custom_mapping_fns")
# Add more imports as needed
from test_transform import test_transform

# Create a registry mapping data source keywords to their transform functions
transform_registry = {
    "testsource_testentity": test_transform,
    # Add more mappings as needed
}


def get_custom_transformer(data_source):
    """
    Get the appropriate transform function for a given data source
    
    Args:
        data_source: String identifier for the data source
        
    Returns:
        The transform function or None if not found
    """
    return transform_registry[data_source]