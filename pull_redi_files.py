import datetime
import os
from prefect.flows import flow
from utils.addepar import fetch_view_from_addepar
from utils.config import ADDEPAR_BILLING_FILES
from utils.egnyte import write_to_egnyte

@flow(name='Pull Redi Files', description='Pulls Redi files from Addepar and writes them to Egnyte')
def pull_redi_files():
    run_date = datetime.datetime.strptime(os.getenv('RUN_DATE'), '%Y-%m-%d') if os.getenv('RUN_DATE') else None
    if not run_date:
        run_date = datetime.datetime.now()
        for _ in range(3):
            run_date -= datetime.timedelta(days=1)
            while run_date.weekday() >= 5:
                run_date -= datetime.timedelta(days=1)
    file_statuses = []
    for billing_type, view_id in ADDEPAR_BILLING_FILES.items():
        formatted_date = run_date.strftime('%Y-%m-%d')
        try: 
            billing_data = fetch_view_from_addepar(
                formatted_date,
                formatted_date,
                view_id,
                output_type='xlsx',
            )
            file_name = f'All_Clients_New_Redi_2_Billing_{billing_type}_{run_date.strftime("%m-%d-%Y")}.txt' if billing_type != 'transactions' else f'{formatted_date} transactions.txt'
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
        except Exception as e:
            print(f"Error occurred while processing {billing_type}: {e}")
            file_statuses.append((billing_type, False))
    return file_statuses

if __name__ == '__main__':
    pull_redi_files()

