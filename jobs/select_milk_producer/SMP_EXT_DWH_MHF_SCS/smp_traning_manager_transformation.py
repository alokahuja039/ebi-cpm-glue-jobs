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

# Script generated for node AWS Glue Data Catalog
companies_ddf = glueContext.create_dynamic_frame.from_catalog(database="smp_pro_mhf_scs_training_master", table_name="companies", transformation_ctx="companies_table")

companyassignments_ddf = glueContext.create_dynamic_frame.from_catalog(database="smp_pro_mhf_scs_training_master", table_name="companyassignments", transformation_ctx="companyassignments_table")

procedures_ddf = glueContext.create_dynamic_frame.from_catalog(database="smp_pro_mhf_scs_training_master", table_name="procedures", transformation_ctx="procedures_table")


traininglog_ddf = glueContext.create_dynamic_frame.from_catalog(database="smp_pro_mhf_scs_training_master", table_name="traininglog", transformation_ctx="traininglog_table")

sql_query_clean_procedures='''
select *
from (select row_number() over
(PARTITION BY companyid,procedureid order by companyid,procedureid,
 cast(concat(year,'-',month,'-',day) as date) desc)
 as rownum,* from companyassignments) as a
where a.rownum = 1
'''
companyassignments_cleaned = spark_data_t.sparkSqlQuery(query=sql_query_clean_procedures,
                                      mapping={"companyassignments": companyassignments_ddf},
                                      transformation_ctx="clean_procedures")


sql_join_company='''select c.id as companyid,
c.name as company_name,
abbreviation, 
procedureid,
ca.year,
ca.month,
ca.day
 from companies c inner
  join companyassignments ca on c.id =ca.companyid '''


companies_procedures_names = spark_data_t.sparkSqlQuery(query=sql_join_company,
                                      mapping={"companyassignments": companyassignments_cleaned,
                                               "companies":companies_ddf},
                                      transformation_ctx="join_companies")

merge_rows_both_company='''SELECT
    CASE
        WHEN COUNT(DISTINCT companyid) = 2 THEN CONCAT_WS(',', COLLECT_LIST(DISTINCT companyid))
        WHEN COUNT(DISTINCT companyid) = 1 THEN MIN(companyid)
    END AS companyid,
    CASE
        WHEN COUNT(DISTINCT companyid) = 2 THEN CONCAT_WS(',', COLLECT_LIST(DISTINCT company_name))
        WHEN COUNT(DISTINCT companyid) = 1 THEN MIN(company_name)
    END AS company_name,
    CASE
        WHEN COUNT(DISTINCT companyid) = 2 THEN CONCAT_WS(',', COLLECT_LIST(DISTINCT abbreviation))
        WHEN COUNT(DISTINCT companyid) = 1 THEN MIN(abbreviation)
    END AS abbreviation,
procedureid
FROM
    companies_procedures_names
GROUP BY
    procedureid 
    order by procedureid,companyid
'''


companies_procedures_names = spark_data_t.sparkSqlQuery(query=merge_rows_both_company,
                                      mapping={"companies_procedures_names": companies_procedures_names},
                                      transformation_ctx="join_companies")



sql_proce_relation='''
select companyid,
company_name,
abbreviation, 
procedureid,
name as procedure_name,
p.year,
p.month,
p.day
 from procedures  p
  inner join companies_procedures_names ca 
  on p.id = ca.procedureid 

'''

companyassignments_completed = spark_data_t.sparkSqlQuery(query=sql_proce_relation,
                                      mapping={"companies_procedures_names": companies_procedures_names,
                                               "procedures":procedures_ddf},
                                      transformation_ctx="merge_procedures")


sql_traning_log_clean ='''select *
from (select row_number() over
(PARTITION BY procedureid, trainingdate, employeeid order by procedureid, trainingdate, employeeid,
 cast(concat(year,'-',month,'-',day) as date) desc)
 as rownum,* from traininglog) as a
where a.rownum = 1 and trainingdate is not null'''


traning_log_clean= spark_data_t.sparkSqlQuery(query=sql_traning_log_clean,
                                      mapping={
                                               "traininglog":traininglog_ddf},
                                      transformation_ctx="completed_data_transformation")

sql_adapt_to_alchemy='''
select 
procedure_name as parent,
procedure_name as activity_title,
cast(trainingdate as timestamp) as training_start_date ,
cast(trainingdate as timestamp) as training_end_date,
cast(result as DECIMAL(38,0)) as user_score,
cast(1 as DECIMAL(8,2)) as passing_score,
cast(trainingdate as timestamp) as subscription_activation_date ,
cast(trainingdate as timestamp)  as subscription_start_date,
cast(employeeid as varchar(255)) as student_key,
cast(ca.procedureid as DECIMAL(38,0)) as parent_key,
cast(null as timestamp) as date_of_hire,
cast(null as timestamp) as date_of_termination,
abbreviation as user_worksite,
cast(null as timestamp) as s_change_date,
t.year,
t.month,
t.day from traininglog t inner join companyassignments_completed ca on t.procedureid=ca.procedureid 
'''

completed_data_transformation= spark_data_t.sparkSqlQuery(query=sql_adapt_to_alchemy,
                                      mapping={"companyassignments_completed": companyassignments_completed,
                                               "traininglog":traning_log_clean},
                                      transformation_ctx="completed_data_transformation")

get_upload_data=GetAndUploadData(glue_job, {}, {})
get_upload_data.upload_data_one_file(completed_data_transformation,"smp/data/TrainingManager/courses_historical_compress/","ebi-pro-master-data","historical_coursers.parquet")

glue_job.job.commit()









































