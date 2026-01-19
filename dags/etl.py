from airflow import DAG
from airflow.operators.python import PythonOperator
import airflow.hooks.postgres_hook as pg
from datetime import datetime, timedelta
import csv
import logging
# from airflow.providers.amazon.aws.hooks.s3.S3Hook import S3Hook

from extract import extract_reddit_data, extract_reddit_comments
from transform import transform_reddit_data
from load import load_reddit_data
from visualize import visualize_reddit_data

def etl(args):
    extract_reddit_data(args['subreddit'], args['limit'], args['time_filter'])
    transform_reddit_data()
    load_reddit_data()
# def postgres_to_s3():
#     # Step 1: Query data and save in text file
#     hook = pg.PostgresHook(postgres_conn_id="postgres_default")
#     conn = hook.get_conn()
#     cursor = conn.cursor()
#     cursor.execute("select * from reddit_posts")
#     with open("dags/get_reddit_posts.txt", "w") as f:
#         csv_writer = csv.writer(f)
#         csv_writer.writerow(i[0] for i in cursor.description)
#         csv_writer.writerows(cursor)
#     cursor.close()
#     conn.close()
#     logging.info("Save data in txt file")

#     # Step 2: Upload into s3
#     s3_hook = S3Hook(aws_conn_id="minio_conn")
#     s3_hook.load_file(
#         filename=f"dags/get_reddit_posts.txt",
#         key="",
#         bucket_name="airflow",
#         replace=True)

with DAG(
    'reddit_etl',
    default_args={
        'owner': 'airflow',
        'retries': 1,
        'retry_delay': timedelta(minutes=5),
    },
    description='A simple Reddit ETL pipeline',
    schedule_interval=timedelta(days=1),
    start_date=datetime(2025, 10, 3), 
    catchup=False
) as dag:

    # extract = PythonOperator(
    #     task_id='extract_reddit_data',
    #     python_callable=extract_reddit_data,
    #     op_kwargs={'subreddit': 'python', 'limit': 20, 'time_filter': 'day'},
    # )

    # transform = PythonOperator(
    #     task_id='transform_reddit_data',
    #     python_callable=transform_reddit_data,
    #     op_kwargs = {'subreddit': 'python'}
    # )

    # extract_comments = PythonOperator(
    #     task_id='extract_reddit_comments',
    #     python_callable=extract_reddit_comments,
    #     op_kwargs={'limit_per_post' : 50}
    # )

    # load = PythonOperator(
    #     task_id='load_reddit_data',
    #     python_callable=load_reddit_data,
    # )

    visual = PythonOperator(
        task_id='visualize_reddit_data',
        python_callable=visualize_reddit_data

    )

    # extract >> transform >> extract_comments >> load >> visual
    visual