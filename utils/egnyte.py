from prefect import logging
from utils.auth import get_api_token
from utils.config import EGNYTE_URL
import requests

def write_to_egnyte(df, file_path):
    logging.info(f'Writing to Egnyte at {file_path}')
    data = df.to_excel(index=False)
    egnyte_api_token = get_api_token('egnyte', EGNYTE_URL + '/puboauth/token')
    requests.post(EGNYTE_URL + '/pubapi/v1/fs-content' + file_path, data=data, headers={'Authorization': f'Bearer {egnyte_api_token}'})
    logging.info(f'Successfully wrote data to Egnyte at {file_path}')