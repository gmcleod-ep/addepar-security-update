import os
import logging
import pandas as pd
import snowflake.connector
from prefect import task


def _sql_string(value):
    return None if pd.isna(value) else str(value)


SECURITY_MASTER_QUERY = """
    SELECT EP_SECURITY_ID FROM ELEVATION_POINT.SECURITY_MASTER.EP_SECURITY_MASTER
    WHERE ADDEPAR_ENTITY_ID = ? OR TICKER = ? OR FIGI = ?
"""

SECURITY_MASTER_INSERT = """
    INSERT INTO ELEVATION_POINT.SECURITY_MASTER.EP_SECURITY_MASTER
        (EP_SECURITY_ID, ADDEPAR_ENTITY_ID, FIGI, TICKER)
    SELECT 'EPS-' || LPAD(TO_VARCHAR(COALESCE(MAX(TRY_TO_NUMBER(SUBSTR(EP_SECURITY_ID, 5))), 0) + 1), 6, '0'),
        ?, ?, ?
    FROM ELEVATION_POINT.SECURITY_MASTER.EP_SECURITY_MASTER
"""

SECURITY_TO_ASSET_CLASS_QUERY = """
    SELECT ac.SUBASSET_TYPE
        FROM ELEVATION_POINT.SECURITY_MASTER.EP_SECURITY_MASTER sm
        JOIN ELEVATION_POINT.SECURITY_MASTER.EP_SECURITY_ASSET_CLASS ac
        ON ac.EP_SECURITY_ID = sm.EP_SECURITY_ID
        WHERE sm.TICKER = ?;
"""

snowflake_connection = None


def get_snowflake_connection():
    global snowflake_connection
    if snowflake_connection is None:
        required = ('SNOWFLAKE_ACCOUNT', 'SNOWFLAKE_USER', 'SNOWFLAKE_API_KEY')
        missing = [name for name in required if not os.getenv(name)]
        if missing:
            raise RuntimeError(f"Missing required environment variables: {', '.join(missing)}")
        snowflake_connection = snowflake.connector.connect(
            account=os.getenv('SNOWFLAKE_ACCOUNT'),
            user=os.getenv('SNOWFLAKE_USER'),
            authenticator='snowflake',
            password=os.getenv('SNOWFLAKE_API_KEY'),
        )
    return snowflake_connection


def fetch_data_from_snowflake(query):
    with get_snowflake_connection().cursor() as cursor:
        cursor.execute(query)
        return cursor.fetch_pandas_all()


@task(name='create security ID updates', persist_result=False)
def fetch_ep_ids(missing):
    from addepar import build_addepar_update
    from config import SECURITY_ID_COLUMN

    results = []
    with get_snowflake_connection().cursor() as cursor:
        for _, row in missing.iterrows():
            entity_id = row['Entity ID']
            ticker = row['Ticker Symbol']
            figi = row['FIGI']
            sql_entity_id = _sql_string(entity_id)
            sql_ticker = _sql_string(ticker)
            sql_figi = _sql_string(figi)
            cursor.execute(
                SECURITY_MASTER_QUERY,
                params=[sql_entity_id, sql_ticker, sql_figi],
                _force_qmark_paramstyle=True,
            )
            ep_id = cursor.fetchone()
            if ep_id:
                logging.info(f'found existing mapping for {ticker}: {ep_id[0]}')
                results.append(
                    build_addepar_update(entity_id, SECURITY_ID_COLUMN, ep_id[0])
                )
                continue

            cursor.execute(
                SECURITY_MASTER_INSERT,
                params=[sql_entity_id, sql_figi, sql_ticker],
                _force_qmark_paramstyle=True,
            )
            cursor.execute(
                SECURITY_MASTER_QUERY,
                params=[sql_entity_id, sql_ticker, sql_figi],
                _force_qmark_paramstyle=True,
            )
            ep_id = cursor.fetchone()
            if ep_id:
                logging.info(f'Inserted new mapping for {ticker}: {ep_id[0]}')
                results.append(
                    build_addepar_update(entity_id, SECURITY_ID_COLUMN, ep_id[0])
                )
    return results
