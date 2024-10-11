import sys
from datetime import datetime
from pathlib import Path
import boto3
from awsglue.utils import getResolvedOptions
import json
from common.mastering.mastering_process import GetAndUploadMaster
from common.process_data.data_process import GetAndUploadData
from common.tools.init_job import InitGlueJob

from common.tools.data_spark import SparkDataTransformation


args = getResolvedOptions(sys.argv, ['JOB_NAME', 'configuration'])
job_name = args['JOB_NAME']
args = json.loads(args['configuration'])
args['JOB_NAME'] = job_name
glue_job = InitGlueJob(args['JOB_NAME'], args)
glue_context = glue_job.glue_context
logger = glue_job.glue_context.get_logger()
spark_data_t = SparkDataTransformation(glue_context)

for table in args['data']:
    origen_source = table['from_source']
    raw_bucket = table['raw_bucket']
    glue_job.args = table
    data_controller = GetAndUploadData(glue_job, raw_bucket, origen_source)
    snowflake_node = data_controller.execute_process()
    bucket = raw_bucket['bucket_name']
    if not origen_source.get('additional_options'):
        date_now = datetime.now()
        year = date_now.strftime("%Y")
        month = date_now.strftime("%m")
        day = date_now.strftime("%d")
        partitions = f"year={year}/month={month}/day={day}"
    prefix = origen_source['additional_options'].replace(' and ', '/').replace(' ', '').replace("'", '')
    prefix = f"{raw_bucket['client_id']}/{origen_source['database']}/{origen_source['table_name']}/{prefix}/"
    logger.info(f"el prefix {prefix} y bucket {bucket}")
    data_controller.delete_info_s3(bucket, prefix)
    amazonS3_node = data_controller.upload_data(snowflake_node)

glue_job.job.commit()
