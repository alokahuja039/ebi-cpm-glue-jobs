import sys
import json
from datetime import datetime
from awsglue.transforms import *

from awsglue.utils import getResolvedOptions
from awsglue import DynamicFrame

from common.tools.init_job import InitGlueJob
from common.process_data.data_process import GetAndUploadData
from pyspark.sql.functions import lit, col

args = getResolvedOptions(sys.argv, ['JOB_NAME', 'configuration'])

job_name = args['JOB_NAME']
args = json.loads(args['configuration'])
args['JOB_NAME'] = job_name

glue_job = InitGlueJob(args['JOB_NAME'], args, corrected=True)
spark = glue_job.spark_session
logger = glue_job.glue_context.get_logger()

data = args['data']
full_table_info = args['full_table']
delta_table_info = args['delta_table']

logger.info(str(data))
logger.info(str(full_table_info))
logger.info(str(delta_table_info))

tdy_date = datetime.today()
tdy_year = tdy_date.year
tdy_month = str(tdy_date.month).zfill(2)
tdy_day = str(tdy_date.day).zfill(2)

# Inicializar listas para almacenar las tablas
full_tables = []
delta_tables = []
full_tables_columns = False
drop_duplicates = False
unic_cols =[]
for args in data:
    logger.info(str(args))
    args['JOB_NAME'] = job_name
    glue_job.args = args

    is_full = False

    if 'full' in args['type'] or 'full_all_cols' in args['type']:

        path = "s3://" + args['bucket_name'] + '/' + args['path_dir'].format(tdy_year, tdy_month, tdy_day)
        full_table = glue_job.glue_context.create_dynamic_frame.from_options(
            connection_type="s3",
            connection_options={"paths": [path]},
            format="parquet"
        )
        logger.info(f"Extracted {full_table.count()} records from {path} parquet file")
        full_tables.append(full_table)
        is_full = True
        if 'full_all_cols' in args['type']:
            full_tables_columns = True
        if 'drop_duplicates' in args['type']:
            drop_duplicates = True
            if args['unic_cols']:
                unic_cols = unic_cols + args['unic_cols']


    if 'delta' in args['type'] and not is_full:

        path = "s3://" + args['bucket_name'] + '/' + args['path_dir']
        today_path = path + f"year={tdy_year}/month={tdy_month}/day={tdy_day}/"
        delta_table = glue_job.glue_context.create_dynamic_frame.from_options(
            connection_type="s3",
            connection_options={"paths": [today_path]},
            format="parquet"
        )
        logger.info(f"Extracted {delta_table.count()} records from {path} parquet file")
        delta_tables.append(delta_table)

    elif 'delta' in args['type'] and is_full:
        delta_tables.append(full_table)

args = {'JOB_NAME': job_name}
glue_job.args = args

if full_tables:
    if full_tables_columns:
        full_tables = [df.toDF() for df in full_tables]
        all_columns = set()
        for df in full_tables:
            all_columns.update(df.columns)
        for i in range(len(full_tables)):
            for column in all_columns:
                if column not in full_tables[i].columns:
                    full_tables[i] = full_tables[i].withColumn(column, lit(None))
            full_tables[i] = full_tables[i].select([col(c) for c in all_columns])
        union_df = full_tables[0]
        for df in full_tables[1:]:
            union_df = union_df.unionByName(df)
        if drop_duplicates:
            if len(unic_cols)>0:
                union_df = union_df.dropDuplicates(unic_cols)
            else:
                union_df = union_df.dropDuplicates()
        combined_full = DynamicFrame.fromDF(union_df, glue_job.glue_context, "union_dynamic_frame")
    else:
        combined_full = full_tables[0]
        for table in full_tables[1:]:
            combined_full = combined_full.union(table)

    combined_full = combined_full.toDF()
    combined_full = DynamicFrame.fromDF(combined_full, glue_job.glue_context, "combined_full_table")
    logger.info(f'Combined full table created with {combined_full.count()} records')

    path_full = full_table_info['path']
    logger.info(path_full)
    get_upload_data = GetAndUploadData(glue_job, {}, {})
    get_upload_data.upload_data_one_file(combined_full, path_full, full_table_info['bucket_name'],
                                         full_table_info['table_name'])

if delta_tables:
    combined_delta = delta_tables[0]
    for table in delta_tables[1:]:
        combined_delta = combined_delta.union(table)

    combined_delta = combined_delta.toDF()
    combined_delta = DynamicFrame.fromDF(combined_delta, glue_job.glue_context, "combined_full_table")
    logger.info(f'Combined delta table created with {combined_delta.count()} records')

    path_delta = delta_table_info['path'] + f"year={tdy_year}/month={tdy_month}/day={tdy_day}/"
    logger.info(path_delta)
    get_upload_data = GetAndUploadData(glue_job, {}, {})
    get_upload_data.upload_data_one_file(combined_delta, path_delta, delta_table_info['bucket_name'],
                                         delta_table_info['table_name'])

glue_job.job.commit()