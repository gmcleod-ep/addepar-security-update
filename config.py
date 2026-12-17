import os

ADDEPAR_URL = 'https://elevationpoint.addepar.com/api/v1'
OPENFIGI_URL = 'https://api.openfigi.com/v3/mapping'
JOB_TIMEOUT_SECONDS = 60 * 5
JOB_POLL_SECONDS = 5
REQUEST_TIMEOUT_SECONDS = 30

MAPPING_COLUMNS = [
    'Cash Mapping (Platform Ops)',
    'Equity Mapping (Platform Ops)',
    'Real Assets Mapping (Platform Ops)',
    'Alternatives Mapping (Platform Ops)',
    'Fixed Income Mapping (Platform Ops)',
]
SUB_ASSET_COLUMN = '_custom_subasset_class_platform_ops_2686868'
SECURITY_ID_COLUMN = '_custom_ep_security_id_2691933'
MISSING_EP_ID_VIEW = '896752'
MISSING_CLASS_VIEW = '911856'


def get_addepar_headers():
    return {
        'Authorization': f"Basic {os.getenv('ADDEPAR_API_KEY')}",
        'Addepar-Firm': '1866',
    }
