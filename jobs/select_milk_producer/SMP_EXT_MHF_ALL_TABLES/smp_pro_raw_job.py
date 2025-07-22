import sys
from awsglue.utils import getResolvedOptions
import json
from common.process_data.raw_process_sql import GetAndUploadRaw
from common.tools.init_job import InitGlueJob
import logging


args = getResolvedOptions(sys.argv, ['JOB_NAME', 'configuration'])
logger2 = logging.getLogger()
logger2.setLevel(logging.INFO)
logger2.info("Logger pruebas de")
job_name = args['JOB_NAME']
args = json.loads(args['configuration'])
args['JOB_NAME'] = job_name
glue_job = InitGlueJob(args['JOB_NAME'], args)
glue_context = glue_job.glue_context
logger = glue_job.glue_context.get_logger()

table = args['table']
connection = args['connection']
bucket = args['bucket']
schema = args['schema']
chunksize = args['chunksize']
data_controller = GetAndUploadRaw(glue_job=glue_job,table=table,conn_data=connection,bucket=bucket,schema_structure=schema,chunksize=chunksize)
prcoess = data_controller._get_extraction_type()
glue_job.job.commit()