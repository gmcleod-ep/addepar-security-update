import os

from prefect.blocks.system import Secret

OPENFIGI_URL = 'https://api.openfigi.com/v3/mapping'
JOB_TIMEOUT_SECONDS = 60 * 5
JOB_POLL_SECONDS = 5
REQUEST_TIMEOUT_SECONDS = 30

ADDEPAR_URL = 'https://elevationpoint.addepar.com/api/v1'
ADDEPAR_BILLING_FILES = {
    'SEC': 785115,
    'APO': 785098,
    'CLI_MGR': 785094,
    'DTPA': 911969
}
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

EGNYTE_URL = 'https://elevationpoint.egnyte.com/puboauth/token'


REQUIRED_SECRET_BLOCKS = (
    'addepar-api-key',
    'openfigi-api-key',
    'snowflake-account',
    'snowflake-user',
    'snowflake-api-key'
)


def get_secret(name):
    env_name = name.upper().replace('-', '_')
    value = os.getenv(env_name)
    if not value:
        value = Secret.load(name).get()
    if not value:
        raise ValueError(
            f"Set environment variable '{env_name}' or Prefect Secret block '{name}'"
        )
    return value


def validate_required_secrets():
    for name in REQUIRED_SECRET_BLOCKS:
        get_secret(name)


def get_addepar_headers():
    return {
        'Authorization': f"Basic {get_secret('addepar-api-key')}",
        'Addepar-Firm': '1866',
    }
