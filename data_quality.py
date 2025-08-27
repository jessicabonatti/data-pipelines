from airflow.hooks.postgres_hook import PostgresHook
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults


class DataQualityOperator(BaseOperator):
    ui_color = '#89DA59'

    @apply_defaults
    def __init__(self,
                 redshift_conn_id="",
                 checks=[],
                 *args, **kwargs):

        super(DataQualityOperator, self).__init__(*args, **kwargs)
        self.redshift_conn_id = redshift_conn_id
        self.checks = checks  # lista de dicts: { 'check_sql': "...", 'expected_result': ... }

    def execute(self, context):
        self.log.info(f"Connecting to Redshift with conn_id {self.redshift_conn_id}")
        redshift = PostgresHook(postgres_conn_id=self.redshift_conn_id)

        if not self.checks or len(self.checks) == 0:
            raise ValueError("No data quality checks provided!")

        for idx, check in enumerate(self.checks):
            sql = check.get("check_sql")
            expected = check.get("expected_result")

            self.log.info(f"Running Data Quality Check {idx+1}: {sql}")
            records = redshift.get_records(sql)

            if len(records) < 1 or len(records[0]) < 1:
                raise ValueError(f"Data quality check {idx+1} failed: no results returned")

            result = records[0][0]
            if result == expected:  # falha se COUNT == 0
                raise ValueError(
                    f"Data quality check {idx+1} failed: got {result}, expected more than {expected}"
                )

            self.log.info(f"Data quality check {idx+1} passed with result {result}")
