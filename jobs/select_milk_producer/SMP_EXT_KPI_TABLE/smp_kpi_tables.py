import sys
import json
from datetime import datetime
import re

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

master_bucket = args['master_bucket']

table_mapping = {}
for table in args['from_source']:
    AthenaTable = glue_job.glue_context.create_dynamic_frame.from_catalog(database=table["database"],
                                                                      table_name=table["table_name"],
                                                                      transformation_ctx=table["table_name"])
    table_mapping[table['table_name']]=AthenaTable
    logger.info(f'Querying data from {table["table_name"]} inside {table["database"]}')

data = args['data']
logger.info(str(data))

for args in data:
    logger.info(str(args))
    args['JOB_NAME'] = job_name
    glue_job.args = args
    aux_mapping = {key: table_mapping[key] for key in args['data_source']}
    
    spark_data_t=SparkDataTransformation(glue_job.glue_context)
    
    #Text from txt file
    text_df = spark.read.text(args['query'])
    SqlQuery1 = ' '.join(row['value'] for row in text_df.collect())
    SqlQuery1 = re.sub('\n',' ',SqlQuery1)
    SqlQuery1 = re.sub('\s+',' ',SqlQuery1)
    logger.info(SqlQuery1)
    
    #SqlQuery1 = args['query']
    KpiTable = spark_data_t.sparkSqlQuery(query=SqlQuery1,
                                          mapping=aux_mapping,
                                          transformation_ctx="kpi_table")  
                                          
    logger.info(f"Data transformed successfully")
    
    if KpiTable.count() > 0:
        logger.info(f"KPI data is not empty")
        
        path_full = f"{master_bucket['client_id']}/{master_bucket['database']}/{args['kpi_name']}"
        parquet_name = args['kpi_name']+".parquet"
        
        logger.info(path_full)
        logger.info(parquet_name)
        
        get_upload_data = GetAndUploadData(glue_job,{}, {})
        get_upload_data.upload_data_one_file(KpiTable,path_full,master_bucket['bucket_name'],parquet_name)
        
glue_job.job.commit()