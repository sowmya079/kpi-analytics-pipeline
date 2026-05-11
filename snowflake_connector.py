"""
utils/snowflake_connector.py
Centralized Snowflake connection management using SQLAlchemy + snowflake-sqlalchemy.
Credentials pulled from environment variables — never hardcoded.
"""

import os
from sqlalchemy import create_engine
from sqlalchemy.engine import Engine


def get_snowflake_engine() -> Engine:
    account   = os.environ["SNOWFLAKE_ACCOUNT"]
    user      = os.environ["SNOWFLAKE_USER"]
    password  = os.environ["SNOWFLAKE_PASSWORD"]
    database  = os.environ.get("SNOWFLAKE_DATABASE", "ANALYTICS_DB")
    warehouse = os.environ.get("SNOWFLAKE_WAREHOUSE", "ANALYTICS_WH")
    role      = os.environ.get("SNOWFLAKE_ROLE", "DATA_PIPELINE")
    schema    = os.environ.get("SNOWFLAKE_SCHEMA", "PUBLIC")

    url = (
        f"snowflake://{user}:{password}@{account}/"
        f"{database}/{schema}"
        f"?warehouse={warehouse}&role={role}"
    )
    return create_engine(url, pool_pre_ping=True, pool_size=5, max_overflow=10)
