import sys
import json
from datetime import datetime

from awsglue.utils import getResolvedOptions

from common.mastering.mastering_process import GetAndUploadMaster
from common.tools.init_job import InitGlueJob
from common.process_data.data_process import GetAndUploadData

args = getResolvedOptions(sys.argv, ['JOB_NAME', 'configuration'])

job_name = args['JOB_NAME']
args = json.loads(args['configuration'])
args['JOB_NAME'] = job_name
glue_job = InitGlueJob(args['JOB_NAME'], args, corrected=True)
spark = glue_job.spark_session
logger = glue_job.glue_context.get_logger()

data = args['data']
logger.info(str(data))

tdy_date = datetime.today()
tdy_year = tdy_date.year
tdy_month = str(tdy_date.month).zfill(2)
tdy_day = str(tdy_date.day).zfill(2)

for args in data:
    args = json.loads(args)
    logger.info(str(args))
    args['JOB_NAME'] = job_name
    glue_job.args = args
    athena = args['from_source']
    master_bucket = args['master_bucket']

    today_select = "year='{year}' and month ='{month}' and day='{day}'"
    logger.info(f'Date: {today_select.format(year=tdy_year, month=tdy_month, day=tdy_day)}')
    AthenaTable_node = glue_job.glue_context.create_dynamic_frame.from_catalog(database=athena['database'],
                                                                               table_name=athena['table_name'],
                                                                               push_down_predicate=today_select.format(
                                                                                   year=tdy_year, month=tdy_month,
                                                                                   day=tdy_day),
                                                                               transformation_ctx=athena['table_name'])
    logger.info('Data extracted successfully')
    if AthenaTable_node.count() > 0:
        logger.info(f"Todays data for {athena['table_name']} is not empty")
        master_controller = GetAndUploadMaster(glue_job, master_bucket, athena)
        mapping = master_controller.create_schema_map()
        ChangeSchema_node = master_controller.mapping_process(AthenaTable_node, mapping)

        prefix = f"{master_bucket['client_id']}/{master_bucket['database']}/{master_bucket['table_name']}"
        GetAndUploadData.delete_info_s3(master_bucket['bucket_name'], prefix)

        AmazonS3_node = master_controller.upload_data(ChangeSchema_node)

glue_job.job.commit()