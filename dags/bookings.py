from airflow.decorators import dag
from datetime import datetime, timedelta

from airflow.providers.google.cloud.transfers.local_to_gcs import LocalFilesystemToGCSOperator # type: ignore
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import GCSToBigQueryOperator # type: ignore
from airflow.providers.google.cloud.operators.bigquery import BigQueryCreateEmptyDatasetOperator # type: ignore
from airflow.operators.python import PythonOperator # type: ignore
from include.soda.check_function import check # type: ignore


from include.dbt.cosmos_config import DBT_PROJECT_CONFIG, DBT_CONFIG # type: ignore
from cosmos.airflow.task_group import DbtTaskGroup # type: ignore
from cosmos.constants import LoadMode # type: ignore
from cosmos.config import RenderConfig # type: ignore

BUCKET = 'hotel-bookings-cs'

# Explicit types for the raw table. The file writes missing countries, agents and
# companies as NULL. `children` stays a string because it also contains "NA";
# the dbt model converts it.
RAW_SCHEMA = [
    {'name': name, 'type': type_, 'mode': 'NULLABLE'}
    for name, type_ in [
        ('hotel', 'STRING'),
        ('is_canceled', 'INT64'),
        ('lead_time', 'INT64'),
        ('arrival_date_year', 'INT64'),
        ('arrival_date_month', 'STRING'),
        ('arrival_date_week_number', 'INT64'),
        ('arrival_date_day_of_month', 'INT64'),
        ('stays_in_weekend_nights', 'INT64'),
        ('stays_in_week_nights', 'INT64'),
        ('adults', 'INT64'),
        ('children', 'STRING'),
        ('babies', 'INT64'),
        ('meal', 'STRING'),
        ('country', 'STRING'),
        ('market_segment', 'STRING'),
        ('distribution_channel', 'STRING'),
        ('is_repeated_guest', 'INT64'),
        ('previous_cancellations', 'INT64'),
        ('previous_bookings_not_canceled', 'INT64'),
        ('reserved_room_type', 'STRING'),
        ('assigned_room_type', 'STRING'),
        ('booking_changes', 'INT64'),
        ('deposit_type', 'STRING'),
        ('agent', 'INT64'),
        ('company', 'INT64'),
        ('days_in_waiting_list', 'INT64'),
        ('customer_type', 'STRING'),
        ('adr', 'FLOAT64'),
        ('required_car_parking_spaces', 'INT64'),
        ('total_of_special_requests', 'INT64'),
        ('reservation_status', 'STRING'),
        ('reservation_status_date', 'DATE'),
    ]
]

@dag(
  start_date=datetime(2024, 1, 1),
  schedule=None,
  catchup=False,
  tags=['bookings'],
  default_args={'retries': 2, 'retry_delay': timedelta(minutes=1)},
)

def bookings():
  #load data to cloud storage in GCP
  upload_csv_to_gcs = LocalFilesystemToGCSOperator(
    task_id='upload_csv_to_gcs',
    src='/usr/local/airflow/include/dataset/hotel_bookings.csv',
    dst='raw/hotel_bookings.csv',
    bucket=BUCKET,
    gcp_conn_id='gcp',
    mime_type='text/csv',
  )
  #create schema into bigQuery
  create_bookings_dataset = BigQueryCreateEmptyDatasetOperator(
    task_id='create_bookings_dataset',
    dataset_id='bookings',
    gcp_conn_id='gcp',
  )
  #load data from gcs to bigQuery
  gcs_to_raw = GCSToBigQueryOperator(
    task_id='gcs_to_raw',
    bucket=BUCKET,
    source_objects=['raw/hotel_bookings.csv'],
    destination_project_dataset_table='bookings.raw_bookings',
    schema_fields=RAW_SCHEMA,
    autodetect=False,
    skip_leading_rows=1,
    src_fmt_configs={'nullMarker': 'NULL'},
    write_disposition='WRITE_TRUNCATE',
    gcp_conn_id='gcp',
  )

  # Run soda quality check for raw bookings data
  soda_check = PythonOperator(
        task_id="soda_quality_check",
        python_callable=check,
        op_kwargs={
            "scan_name": "check_load",
            "checks_subpath": "sources/raw_bookings_check.yml",
            "data_source": "bookings",
            "config_file": "/usr/local/airflow/include/soda/configuration.yml",
        },
    )

  # Add dbt transformation task group
  transform = DbtTaskGroup(
        group_id='transform',
        project_config=DBT_PROJECT_CONFIG,
        profile_config=DBT_CONFIG,
        render_config=RenderConfig(
            load_method=LoadMode.DBT_LS,
            select=['path:models/transform']
        )
    )
  
  # Run Soda quality check for transformed data
  soda_check_transform = PythonOperator(
        task_id="soda_quality_check_transform",
        python_callable=check,
        op_kwargs={
            "scan_name": "check_transform",
            "checks_subpath": "transform",
            "data_source": "bookings",
            "config_file": "/usr/local/airflow/include/soda/configuration.yml",
        },
    )

  upload_csv_to_gcs >> create_bookings_dataset >> gcs_to_raw >> soda_check >> transform >> soda_check_transform

bookings()
