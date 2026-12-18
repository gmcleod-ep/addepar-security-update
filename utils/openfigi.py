import time

import pandas as pd
import requests
from prefect import task
from prefect.logging import get_run_logger

from utils.config import OPENFIGI_URL, REQUEST_TIMEOUT_SECONDS, get_secret


@task(name='map CUSIPs to FIGI', persist_result=False)
def fetch_figi_codes(cusips):
    """Map CUSIPs to FIGI data."""
    logger = get_run_logger()
    headers = {
        'Content-Type': 'application/json',
        'X-OPENFIGI-APIKEY': get_secret('openfigi-api-key'),
    }
    cusips = sorted({
        str(cusip).strip()
        for cusip in cusips
        if not pd.isna(cusip) and str(cusip).strip()
    })
    results = []
    i = 0
    while i < len(cusips):
        batch = cusips[i:i + 100]
        response = requests.post(
            OPENFIGI_URL,
            headers=headers,
            json=[{'idType': 'ID_CUSIP', 'idValue': cusip} for cusip in batch],
            timeout=REQUEST_TIMEOUT_SECONDS,
        )
        if response.status_code == 429:
            wait = int(response.headers.get('ratelimit-reset', 60) or 60)
            logger.info('OpenFIGI rate limit hit; sleeping %s seconds', wait)
            time.sleep(wait + 1)
            continue
        if response.status_code != 200:
            logger.warning(
                'OpenFIGI request failed %s: %s',
                response.status_code,
                response.text,
            )
            i += len(batch)
            continue
        for cusip, item in zip(batch, response.json()):
            data = item.get('data') or []
            if not data:
                continue
            first = data[0]
            results.append({
                'CUSIP': cusip,
                'FIGI': first.get('compositeFIGI') or first.get('figi'),
                'FIGI_TICKER': first.get('ticker'),
            })
        i += len(batch)
    logger.info('OpenFIGI resolved %d of %d CUSIPs', len(results), len(cusips))
    return pd.DataFrame(results)
