import logging
from soda.scan import Scan # type: ignore

# Configure logging for Airflow
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def check(scan_name, checks_subpath=None, data_source='bookings', project_root='include',
          config_file=None):

    logger.info('Running Soda Scan for scan_name: %s', scan_name)
    
    # Default config file path if not provided
    config_file = config_file or f'{project_root}/soda/configuration.yml'
    checks_path = f'{project_root}/soda/checks'

    if checks_subpath:
        checks_path += f'/{checks_subpath}'

    scan = Scan()
    scan.set_verbose()
    scan.add_configuration_yaml_file(config_file)
    scan.set_data_source_name(data_source)
    scan.add_sodacl_yaml_files(checks_path)
    scan.set_scan_definition_name(scan_name)

    # Execute the scan
    result = scan.execute()
    logger.info('Soda Scan logs:\n%s', scan.get_logs_text())

    # Extract and log detailed scan results
    check_results = scan.get_scan_results().get('checks', [])
    logger.info('Soda Scan Results for %s:', scan_name)
    for result_row in check_results:
        logger.info('Check: %s, Outcome: %s', result_row.get('name'), result_row.get('outcome'))

    # Exit codes: 0 = pass, 1 = warnings only, 2 = failed checks, 3 = errors
    if result >= 2:
        logger.error('Soda Scan failed with exit code: %s', result)
        raise ValueError(f'Soda Scan failed with exit code: {result}')

    return result
