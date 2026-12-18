import time
import pandas as pd
import requests
from prefect import task
from prefect.logging import get_run_logger

from utils.config import (
    ADDEPAR_URL,
    JOB_POLL_SECONDS,
    JOB_TIMEOUT_SECONDS,
    REQUEST_TIMEOUT_SECONDS,
    get_addepar_headers,
)


def build_addepar_update(entity_id, column, subasset_class):
    return {
        'id': str(entity_id),
        'type': 'entities',
        'attributes': {
            column: [
                {
                    'date': None,
                    'value': subasset_class,
                    'weight': 1.0,
                }
            ]
        },
    }


@task(name='fetch Addepar view', persist_result=False)
def fetch_view_from_addepar(start_date, end_date, view_id):
    view = requests.get(
        f'{ADDEPAR_URL}/portfolio/views/{view_id}',
        headers=get_addepar_headers(),
        timeout=REQUEST_TIMEOUT_SECONDS,
    )
    view.raise_for_status()
    view_params = view.json()['data']['attributes']['parameters']
    params = {
        key: view_params[key]
        for key in ('columns', 'groupings', 'filters')
        if key in view_params
    }
    params.update(
        portfolio_type='firm',
        portfolio_id=[1],
        output_type='csv',
        start_date=start_date,
        end_date=end_date,
    )
    body = {
        'data': {
            'type': 'jobs',
            'attributes': {
                'job_type': 'portfolio_query',
                'parameters': params,
            },
        }
    }
    headers = {**get_addepar_headers(), 'Content-Type': 'application/vnd.api+json'}
    created = requests.post(
        f'{ADDEPAR_URL}/jobs',
        headers=headers,
        json=body,
        timeout=REQUEST_TIMEOUT_SECONDS,
    )
    created.raise_for_status()
    job_id = created.json()['data']['id']

    deadline = time.monotonic() + JOB_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        result = requests.get(
            f'{ADDEPAR_URL}/jobs/{job_id}',
            headers=get_addepar_headers(),
            timeout=REQUEST_TIMEOUT_SECONDS,
        )
        result.raise_for_status()
        body = result.json()
        attributes = body['data']['attributes']
        if 'total' in attributes:
            names = {
                column['key']: column['display_name']
                for column in body['meta']['columns']
            }
            rows = []
            for child in attributes['total']['children']:
                row = {
                    names.get(key, key): value
                    for key, value in child['columns'].items()
                }
                row['Security'] = (child.get('name') or '').strip()
                row['Entity ID'] = child['entity_id']
                rows.append(row)
            return pd.DataFrame(rows)

        status = str(attributes.get('status', '')).lower()
        if status not in (
            'queued',
            'pending',
            'running',
            'in progress',
            'in_progress',
        ):
            raise RuntimeError(
                f'Addepar job {job_id} for view {view_id} ended with status {status!r}'
            )
        time.sleep(JOB_POLL_SECONDS)

    raise TimeoutError(
        f'Addepar job {job_id} for view {view_id} '
        f'did not finish in {JOB_TIMEOUT_SECONDS}s'
    )


@task(name='update Addepar entities', persist_result=False)
def update_addepar_entities(updates):
    logger = get_run_logger()
    entity_url = ADDEPAR_URL + '/entities'
    headers = {**get_addepar_headers(), 'Content-Type': 'application/vnd.api+json'}
    applied = []
    for i in range(0, len(updates), 100):
        batch = updates[i:i + 100]
        response = requests.patch(
            entity_url,
            headers=headers,
            json={'data': batch},
            timeout=REQUEST_TIMEOUT_SECONDS,
        )
        if response.status_code not in (200, 202):
            logger.warning(
                'Failed to update entities %d-%d: %s: %s',
                i,
                i + len(batch),
                response.status_code,
                response.text,
            )
            continue
        applied.extend(batch)
    logger.info(
        'Updated %d of %d entities in Addepar',
        len(applied),
        len(updates),
    )
    return applied
