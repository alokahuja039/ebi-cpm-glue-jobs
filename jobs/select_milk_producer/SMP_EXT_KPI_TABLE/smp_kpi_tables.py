import sys
import json
from datetime import datetime

from awsglue.utils import getResolvedOptions

from common.mastering.mastering_process import GetAndUploadMaster
from common.tools.init_job import InitGlueJob
from common.process_data.data_process import GetAndUploadData
from common.tools.data_spark import SparkDataTransformation

args = getResolvedOptions(sys.argv, ['JOB_NAME', 'configuration'])

job_name = args['JOB_NAME']
args = json.loads(args['configuration'])
args['JOB_NAME'] = job_name

glue_job = InitGlueJob(args['JOB_NAME'], args,corrected=True)
spark = glue_job.spark_session
logger = glue_job.glue_context.get_logger()

data = args['data']
logger.info(str(data))

for args in data:
    #args = json.loads(args)
    logger.info(str(args))
    args['JOB_NAME'] = job_name
    glue_job.args = args
    athena = args['from_source']
    master_bucket = args['master_bucket']
    kpi_info = args['kpi']
    
    spark_data_t=SparkDataTransformation(glue_job.glue_context)

    
    AthenaTable = glue_job.glue_context.create_dynamic_frame.from_catalog(database=athena["database"],
                                                                          table_name=athena["table_name"],
                                                                          transformation_ctx="active_employee_table")
        
    logger.info('Data extracted successfully')
    logger.info(f'Querying data from {athena["table_name"]} inside {athena["database"]}')
    SqlQuery1 = kpi_info['query']
    KpiTable = spark_data_t.sparkSqlQuery(query=SqlQuery1,
                                          mapping={"table_for_kpi": AthenaTable},
                                          transformation_ctx="kpi_table")  
                                          
    logger.info(f"Data transformed successfully")
    
    if KpiTable.count() > 0:
        logger.info(f"KPI data is not empty")
        
        path_full = f"{master_bucket['client_id']}/{master_bucket['database']}/{master_bucket['table_name']}"
        parquet_name = master_bucket['table_name']+".parquet"
        
        logger.info(path_full)
        logger.info(parquet_name)
        
        get_upload_data = GetAndUploadData(glue_job,{}, {})
        get_upload_data.upload_data_one_file(KpiTable,path_full,master_bucket['bucket_name'],parquet_name)
        
glue_job.job.commit()