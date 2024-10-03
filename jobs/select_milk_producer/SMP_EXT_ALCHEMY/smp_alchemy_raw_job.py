import sys
from pathlib import Path
import boto3
from awsglue.utils import getResolvedOptions
import json
from common.mastering.mastering_process import GetAndUploadMaster
from common.tools.init_job import InitGlueJob
from jobs.select_milk_producer.SMP_EXT_WORKDAY.smp_workday_master_transformation import master_bucket

args = getResolvedOptions(sys.argv, ['JOB_NAME', 'configuration'])
job_name = args['JOB_NAME']
args['configuration'] = {'tables': [{
    'schema': {"particion_master": [
        "year",
        "month",
        "day"
    ]},
    'from_source': {'table_name': 'DM_LP_REPORT', 'additional_options': "year='2024' and month='10' and day='02'",
                    'connection_type': 'snowflake',
                    'connection_name': 'ebi-pro-smp-snowflake-connection', 'database': 'CONTINENTALDAIRY',
                    'query': "select * from   CONTINENTALDAIRY.ALCHEMY_CONTINENTALDAIRY_LIVE.DM_LP_REPORT"},
    'raw_bucket': {"conn_id": "s3_services",
                   "bucket_name": "ebi-pro-master-data",
                   "client_id": "smp/data",
                   "database": "alchemy",
                   "scope": "smp/data/"}
}]

}
args = json.loads(args['configuration'])
args['JOB_NAME'] = job_name
glue_job = InitGlueJob(args['JOB_NAME'], args)
glue_context = glue_job.glue_context
logger = glue_job.glue_context.get_logger()

for table in args['tables']:
    origen_source = args['from_source']
    raw_bucket = args['raw_bucket']
    glue_job.args = args
    master_controller = GetAndUploadMaster(glue_job, raw_bucket, origen_source)
    Snowflake_node1727887076542 = glue_context.create_dynamic_frame.from_options(
        connection_type=origen_source['connection_type'], connection_options={"autopushdown": "on",
                                                                              "query": origen_source['query'],
                                                                              "connectionName": origen_source[
                                                                                  'connection_name'],
                                                                              "sfDatabase": origen_source['database']},
        transformation_ctx=f"Snowflake_node_{origen_source['table_name']}")
    client = boto3.client('s3')
    bucket = raw_bucket['bucket_name']
    paginator = client.get_paginator('list_objects_v2')
    prefix = origen_source['additional_options'].replace(' and ', '/').replace(' ', '').replace("'", '')
    prefix = f"{raw_bucket['client_id']}/{master_bucket['database']}/{origen_source['table_name']}/{prefix}/"
    logger.info(f"el prefix {prefix} y bucket {bucket}")
    pages = paginator.paginate(Bucket=bucket, Prefix=prefix)
    particulars = []
    for page in pages:
        if 'Contents' in page:
            names = page['Contents']
            for name in names:
                client.delete_object(Bucket=bucket, Key=name['Key'])
    AmazonS3_node1725925062981 = master_controller.upload_data(Snowflake_node1727887076542)

glue_job.job.commit()
