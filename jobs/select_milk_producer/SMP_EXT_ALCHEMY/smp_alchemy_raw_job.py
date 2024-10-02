import sys
from pathlib import Path
import boto3
from awsglue.utils import getResolvedOptions
import json
from common.mastering.mastering_process import GetAndUploadMaster
from common.tools.init_job import InitGlueJob

args = getResolvedOptions(sys.argv, ['JOB_NAME', 'configuration'])
job_name = args['JOB_NAME']
args = json.loads(args['configuration'])
args['JOB_NAME'] = job_name
glue_job = InitGlueJob(args['JOB_NAME'], args)
glue_context = glue_job.glue_context
logger = glue_job.glue_context.get_logger()

for table in args['tables']:
# Script generated for node Snowflake
    Snowflake_node1727887076542 = glue_context.create_dynamic_frame.from_options(connection_type=table['connection_type'], connection_options={"autopushdown": "on", "query": "select * from   CONTINENTALDAIRY.ALCHEMY_CONTINENTALDAIRY_LIVE.DM_LP_REPORT", "connectionName": table['connection_name'], "sfDatabase": table['database']}, transformation_ctx=f"Snowflake_node_{table['table_name']}")


glue_job.job.commit()