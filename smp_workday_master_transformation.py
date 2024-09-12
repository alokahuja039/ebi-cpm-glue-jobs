import sys
from awsglue.utils import getResolvedOptions
import json
from common.mastering.mastering_process import GetAndUploadMaster
from common.tools.init_job import InitGlueJob

args = getResolvedOptions(sys.argv, ['JOB_NAME','configuration'])
job_name = args['JOB_NAME']
args = json.loads(args['configuration'])
args['JOB_NAME']=job_name

glue_job = InitGlueJob(args['JOB_NAME'], args)

athena = args['from_source']
master_bucket = args['master_bucket']
campos = []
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
    AmazonS3_node1725925062981 = master_controller.upload_data(ChangeSchema_node)
    logger.info("pase upload_data proces")
glue_job.job.commit()