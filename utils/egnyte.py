from io import BytesIO
import logging
from urllib.parse import quote
import requests
from utils.auth import get_api_token
from utils.config import EGNYTE_BASE_URL, REQUEST_TIMEOUT_SECONDS

def write_to_egnyte(df, file_path, file_format='xlsx'):
    logger = logging.getLogger(__name__)
    logger.info('Writing %s file to Egnyte at %s', file_format, file_path)

    if file_format == 'xlsx':
        output_file = BytesIO()
        df.to_excel(output_file, index=False)
        file_content = output_file.getvalue()
    elif file_format == 'txt':
        file_content = df.to_csv(index=False, sep='\t').encode('utf-8')
    else:
        raise ValueError(f'Unsupported Egnyte file format: {file_format}')

    token = get_api_token('egnyte', f'{EGNYTE_BASE_URL}/puboauth/token')
    upload_url = (
        f'{EGNYTE_BASE_URL}/pubapi/v1/fs-content'
        f'{quote(file_path, safe="/")}'
    )
    response = requests.post(
        upload_url,
        data=file_content,
        headers={
            'Authorization': f'Bearer {token}',
            'Content-Type': 'application/octet-stream',
        },
        timeout=REQUEST_TIMEOUT_SECONDS,
    )
    response.raise_for_status()
    logger.info('Successfully wrote file to Egnyte at %s', file_path)
