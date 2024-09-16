import sys

import boto3
from awsglue.utils import getResolvedOptions
import json
from common.mastering.mastering_process import GetAndUploadMaster
from common.tools.init_job import InitGlueJob

args = getResolvedOptions(sys.argv, ['JOB_NAME','configuration'])
job_name = args['JOB_NAME']
args = json.loads(args['configuration'])
args['JOB_NAME']=job_name
glue_job = InitGlueJob(args['JOB_NAME'], args)
data = args['data']
i = 0
for config in data:
    config['JOB_NAME'] = job_name
    glue_job.args=config
    athena = args['from_source']
    master_bucket = args['master_bucket']
    logger = glue_job.glue_context.get_logger()
    logger.info("s3_key: aver si aparece")
    master_controller = GetAndUploadMaster(glue_job, master_bucket, athena)
    AWSGlueDataCatalog_node = master_controller.get_data()
    logger.info("Minim")
    # logger.info(AWSGlueDataCatalog_node)
    logger.info(f"contador {AWSGlueDataCatalog_node.count()}")
    if AWSGlueDataCatalog_node.count() > 0:
        logger.info("soy mayor a 0")
        mapping = master_controller.create_schema_map()
        logger.info("pase map")
        ChangeSchema_node = master_controller.mapping_process(AWSGlueDataCatalog_node, mapping)
        logger.info("pase mapping proces")
        s3_res = boto3.resource('s3')
        bucket =master_bucket['bucket_name']
        # Add any logic to derive required prefix based on year/month/day
        prefix = athena['additional_options'].replace(' and ','/').replace(' ','').replace("'",'')
        prefix = f"s3://{master_bucket['client_id']}/data/{master_bucket['database']}/{athena['table_name']}/{prefix}/"
        i = i+1
        glue_job.glue_context.purge_s3_path(prefix,{"retentionPeriod":0},transformation_ctx=f"delete_file_{i}")
        AmazonS3_node1725925062981 = master_controller.upload_data(ChangeSchema_node)
        logger.info("pase upload_data proces")
glue_job.job.commit()