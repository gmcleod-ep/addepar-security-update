import logging
import os

import pandas as pd

from addepar import (
    fetch_view_from_addepar,
    update_addepar_entities,
)
from classification import classify_securities
from config import (
    MISSING_CLASS_VIEW,
    MISSING_EP_ID_VIEW,
)
from openfigi import fetch_figi_codes
from snowflake_helpers import fetch_ep_ids


def main():
    logging.basicConfig(level=logging.INFO, format='%(levelname)s %(message)s', force=True)
    missing_api_settings = [
        name for name in ('ADDEPAR_API_KEY', 'OPENFIGI_API_KEY')
        if not os.getenv(name)
    ]
    if missing_api_settings:
        raise RuntimeError(f"Missing required environment variables: {', '.join(missing_api_settings)}")

    today = pd.Timestamp.today().normalize()
    start_date, end_date = (today - pd.DateOffset(months=1)).strftime('%Y-%m-%d'), today.strftime('%Y-%m-%d')

    unidentified_securities = fetch_view_from_addepar(start_date, end_date, MISSING_EP_ID_VIEW)
    figi_codes = fetch_figi_codes(unidentified_securities['CUSIP'].to_list())
    unidentified_securities = unidentified_securities.merge(figi_codes, on='CUSIP', how='left')
    ep_ids = fetch_ep_ids(unidentified_securities)

    unclassified_securities = fetch_view_from_addepar(start_date, end_date, MISSING_CLASS_VIEW)
    ep_classes = classify_securities(unclassified_securities)

    update_addepar_entities(ep_ids + ep_classes)

if __name__ == '__main__':
    main()





