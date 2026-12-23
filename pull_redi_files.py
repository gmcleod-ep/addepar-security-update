import datetime
import os

from prefect.artifacts import create_table_artifact
from prefect.flows import flow
from prefect.logging import get_run_logger

from utils.addepar import fetch_view_from_addepar
from utils.config import ADDEPAR_BILLING_FILES
from utils.egnyte import write_to_egnyte


@flow(name='Pull Redi Files', description='Pulls Redi files from Addepar and writes them to Egnyte')
def pull_redi_files():
    logger = get_run_logger()
    run_date = datetime.datetime.strptime(os.getenv('RUN_DATE'), '%Y-%m-%d') if os.getenv('RUN_DATE') else None
    if not run_date:
        run_date = datetime.datetime.now()
        for _ in range(3):
            run_date -= datetime.timedelta(days=1)
            while run_date.weekday() >= 5:
                run_date -= datetime.timedelta(days=1)

    formatted_date = run_date.strftime('%Y-%m-%d')
    logger.info('Starting Redi file update for %s', formatted_date)
    file_statuses = []
    failed_files = []
    for billing_type, view_id in ADDEPAR_BILLING_FILES.items():
        logger.info('Processing %s billing file from Addepar view %s', billing_type, view_id)
        file_name = f'All_Clients_New_Redi_2_Billing_{billing_type}_{run_date.strftime("%m-%d-%Y")}.txt' if billing_type != 'transactions' else f'{formatted_date} transactions.txt'
        try:
            billing_data = fetch_view_from_addepar(
                formatted_date,
                formatted_date,
                view_id,
                output_type='xlsx',
            )
            archive_file_path = (
                f'/Shared/Elevation Point Home Office/Strategic Partners/Redi 2/'
                f'Archives-Dev/{run_date.strftime("%Y")}/'
                f'{run_date.strftime("%B")}/{run_date.strftime("%m.%d.%Y")}/'
                + file_name
            )
            write_to_egnyte(billing_data, archive_file_path, file_format='txt')
            sftp_path = (
                f'/Shared/Elevation Point Home Office/Strategic Partners/Redi 2/'
                f'SFTP Data Feed (Shared Externally)/UAT/Imports/'
                + file_name
            )
            write_to_egnyte(billing_data, sftp_path, file_format='txt')
            logger.info('Successfully wrote %s billing file to Egnyte', billing_type)
            file_statuses.append({
                'Billing type': billing_type,
                'File': file_name,
                'Status': 'Success',
            })
        except Exception as e:
            logger.exception('Error occurred while processing %s: %s', billing_type, e)
            file_statuses.append({
                'Billing type': billing_type,
                'File': file_name,
                'Status': 'Failed',
            })
            failed_files.append((billing_type, False))
    create_table_artifact(
        key='redi-file-statuses',
        description=f'Redi billing file statuses for {formatted_date}',
        table=file_statuses,
    )
    logger.info(
        'Finished Redi file update for %s; %d of %d billing files failed',
        formatted_date,
        len(failed_files),
        len(ADDEPAR_BILLING_FILES)
    )
    return failed_files

if __name__ == '__main__':
    pull_redi_files()

