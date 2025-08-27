from datetime import datetime, timedelta
from airflow.decorators import dag
from airflow.operators.dummy import DummyOperator
from final_project_operators.stage_redshift import StageToRedshiftOperator
from final_project_operators.load_fact import LoadFactOperator
from final_project_operators.load_dimension import LoadDimensionOperator
from final_project_operators.data_quality import DataQualityOperator
from udacity.common import final_project_sql_statements as sql_statements

default_args = {
    'owner': 'udacity',
    'depends_on_past': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'email_on_retry': False,
    'start_date': datetime(2024, 1, 1),
    'catchup': False
}

@dag(
    default_args=default_args,
    description='Load and transform data in Redshift with Airflow',
    schedule_interval='0 * * * *'
)
def final_project():

    start_operator = DummyOperator(task_id='Begin_execution')

    # Staging tasks
    stage_events_to_redshift = StageToRedshiftOperator(
        task_id='Stage_events',
        redshift_conn_id="redshift",
        aws_credentials_id="aws_credentials",
        table="staging_events",
        s3_bucket="jessica-udacity-dend",
        s3_key="log-data",
        region="us-east-1",
        json_path="s3://jessica-udacity-dend/log_json_path.json"
    )

    stage_songs_to_redshift = StageToRedshiftOperator(
        task_id='Stage_songs',
        redshift_conn_id="redshift",
        aws_credentials_id="aws_credentials",
        table="staging_songs",
        s3_bucket="jessica-udacity-dend",
        s3_key="song-data",
        region="us-east-1",
        json_path="auto"
    )

    # Fact table
    load_songplays_table = LoadFactOperator(
        task_id='Load_songplays_fact_table',
        redshift_conn_id="redshift",
        table="songplays",
        sql_query=sql_statements.SqlQueries.songplay_table_insert
    )

    # Dimensions
    load_user_dimension_table = LoadDimensionOperator(
        task_id='Load_user_dim_table',
        redshift_conn_id="redshift",
        table="users",
        sql_query=sql_statements.SqlQueries.user_table_insert,
        mode="truncate-insert"
    )

    load_song_dimension_table = LoadDimensionOperator(
        task_id='Load_song_dim_table',
        redshift_conn_id="redshift",
        table="songs",
        sql_query=sql_statements.SqlQueries.song_table_insert,
        mode="truncate-insert"
    )

    load_artist_dimension_table = LoadDimensionOperator(
        task_id='Load_artist_dim_table',
        redshift_conn_id="redshift",
        table="artists",
        sql_query=sql_statements.SqlQueries.artist_table_insert,
        mode="truncate-insert"
    )

    load_time_dimension_table = LoadDimensionOperator(
        task_id='Load_time_dim_table',
        redshift_conn_id="redshift",
        table="time",
        sql_query=sql_statements.SqlQueries.time_table_insert,
        mode="truncate-insert"
    )

    # Data Quality
    run_quality_checks = DataQualityOperator(
        task_id='Run_data_quality_checks',
        redshift_conn_id="redshift",
        checks=[
            {'check_sql': "SELECT COUNT(*) FROM songplays", 'expected_result': 0},
            {'check_sql': "SELECT COUNT(*) FROM users", 'expected_result': 0},
            {'check_sql': "SELECT COUNT(*) FROM songs", 'expected_result': 0},
            {'check_sql': "SELECT COUNT(*) FROM artists", 'expected_result': 0},
            {'check_sql': "SELECT COUNT(*) FROM time", 'expected_result': 0}
        ]
    )

    end_operator = DummyOperator(task_id='Stop_execution')

    # Dependencies
    start_operator >> [stage_events_to_redshift, stage_songs_to_redshift]
    [stage_events_to_redshift, stage_songs_to_redshift] >> load_songplays_table
    load_songplays_table >> [
        load_user_dimension_table,
        load_song_dimension_table,
        load_artist_dimension_table,
        load_time_dimension_table
    ]
    [
        load_user_dimension_table,
        load_song_dimension_table,
        load_artist_dimension_table,
        load_time_dimension_table
    ] >> run_quality_checks
    run_quality_checks >> end_operator


final_project_dag = final_project()
