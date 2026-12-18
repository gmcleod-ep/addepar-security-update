import pandas as pd
from prefect import flow
from prefect.logging import get_run_logger

from utils.addepar import (
    fetch_view_from_addepar,
    update_addepar_entities,
)
from utils.classification import classify_securities
from utils.config import (
    MISSING_CLASS_VIEW,
    MISSING_EP_ID_VIEW,
    validate_required_secrets,
)
from utils.openfigi import fetch_figi_codes
from utils.snowflake_helpers import fetch_ep_ids
import urllib.request


@flow(name='update Addepar security data')
def main():
    logger = get_run_logger()
    validate_required_secrets()
    today = pd.Timestamp.today().normalize()
    start_date, end_date = (today - pd.DateOffset(months=1)).strftime('%Y-%m-%d'), today.strftime('%Y-%m-%d')

    updates = []
    unidentified_securities = fetch_view_from_addepar(
        start_date, end_date, MISSING_EP_ID_VIEW
    )
    if len(unidentified_securities) > 0:
        figi_codes = fetch_figi_codes(unidentified_securities['CUSIP'].to_list())
        if len(figi_codes) > 0:
            securities_with_figi = unidentified_securities.merge(
                figi_codes, on='CUSIP', how='left'
            )
            updates.extend(fetch_ep_ids(securities_with_figi))
    else:
        logger.info('No New Securities')

    unclassified_securities = fetch_view_from_addepar(
        start_date, end_date, MISSING_CLASS_VIEW
    )
    if len(unclassified_securities) > 0:
        updates.extend(classify_securities(unclassified_securities))
    else:
        logger.info('No New Mappings')

    if len(updates) > 0:
        update_addepar_entities(updates)

if __name__ == '__main__':
    main()





