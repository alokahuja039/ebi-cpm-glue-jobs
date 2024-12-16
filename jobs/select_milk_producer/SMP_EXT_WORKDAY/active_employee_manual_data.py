import sys
from awsglue.transforms import ResolveChoice
from awsglue.utils import getResolvedOptions

import logging

from common.process_data.data_process import GetAndUploadData
from common.tools.data_spark import SparkDataTransformation
from common.tools.init_job import InitGlueJob

logger2 = logging.getLogger()
logger2.setLevel(logging.DEBUG)

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
job_name = args['JOB_NAME']
args = {}
args['JOB_NAME'] = job_name
glue_job = InitGlueJob(args['JOB_NAME'], args)
glueContext = glue_job.glue_context
spark = glueContext.spark_session
logger = glueContext.get_logger()
spark_data_t = SparkDataTransformation(glueContext)

amazon_node = glueContext.create_dynamic_frame.from_options(format_options={"withHeader": True} , connection_type="s3",
                                                                           format='csv',
                                                                           connection_options={
                                                                               "paths": ["s3://ebi-pro-config-data/smp/data/active_employee/initial_load.csv"] },
                                                                           transformation_ctx="AmazonS3_node_get_data")

amazon_node = ResolveChoice.apply(amazon_node, specs=[('employee_id', "cast:bigint"),('hire_date', "cast:date")])
bucket_data = {"bucket_name": "ebi-pro-master-data", "client_id": "smp/data", "database": "workday"}

origen_source = {"table_name": "active_employee"}
glue_job.args['schema'] = {}
glue_job.args['schema']['partition'] = [
    "year",
    "month",
    "day"
]
data_controller = GetAndUploadData(glue_job, bucket_data, origen_source)
amazonS3_node = data_controller.upload_data(amazon_node)

glue_job.job.commit()