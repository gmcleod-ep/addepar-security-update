import requests
from prefect import logging

from utils.config import get_secret


def get_api_token(platform, url):
    request_body = {
        'client_id': get_secret(f'{platform}-client-id'),
        'client_secret': get_secret(f'{platform}-client-secret'),
        'grant_type': 'password',
        'username': get_secret(f'{platform}-username'),
        'password': get_secret(f'{platform}-password')
    }
    response = requests.post(url, data=request_body)
    if response.status_code == 200:
        return response.json()['access_token']
    else:
        logging.error(f'Failed to get {platform} API token: {response.status_code} - {response.text}')
        raise Exception(f'Failed to get {platform} API token')