import re

import pandas as pd
from prefect import task

from utils.config import MAPPING_COLUMNS, SUB_ASSET_COLUMN
from utils.addepar import build_addepar_update
from utils.snowflake_helpers import (
    SECURITY_TO_ASSET_CLASS_QUERY,
    get_snowflake_connection,
)


OPTION_NAME_RE = re.compile(
    r'^\s*(?:call|put)\s+([A-Za-z0-9.\-]+)\s+@',
    re.I,
)


def classify_option(name):
    """Return the option's sub-asset class, or None when unknown or ambiguous."""
    match = OPTION_NAME_RE.match(name or '')
    if not match:
        return None

    ticker = match.group(1).upper()
    with get_snowflake_connection().cursor() as cursor:
        cursor.execute(
            SECURITY_TO_ASSET_CLASS_QUERY,
            params=[ticker],
            _force_qmark_paramstyle=True,
        )
        subasset_classes = {
            row[0]
            for row in cursor.fetchall()
            if row and row[0] is not None
        }
        if len(subasset_classes) == 1:
            return subasset_classes.pop()
    return None


@task(name='classify securities', persist_result=False)
def classify_securities(unclassified_securities):
    result = []
    for _, row in unclassified_securities.iterrows():
        if row['Model Type'] == 'Option':
            subasset_class = classify_option(row['Ticker Symbol'])
            if subasset_class:
                result.append(
                    build_addepar_update(
                        row['Entity ID'],
                        SUB_ASSET_COLUMN,
                        subasset_class,
                    )
                )
            continue

        for asset_column in MAPPING_COLUMNS:
            value = row[asset_column]
            if pd.notna(value) and value != ' ':
                result.append(
                    build_addepar_update(
                        row['Entity ID'],
                        SUB_ASSET_COLUMN,
                        value,
                    )
                )
                break
    return result
