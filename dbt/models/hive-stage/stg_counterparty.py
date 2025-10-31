import sys
from pathlib import Path
import pendulum

repo_root = Path.cwd().parents[1]
libs_path = f"{repo_root}/libs"
config_path = f"{repo_root}/config"
metadata_path = f"{repo_root}/metadata"
sys.path.append(libs_path)
sys.path.append(config_path)

from libs.feedprocessing.extraction import extract_entity

def model(dbt, session):
    dbt.configure(
        materialized="table",
        file_format="delta",
        schema="default"
        )

    df = extract_entity("hm_treasury","counterparty","2025/08/10", session)
    
    return df
