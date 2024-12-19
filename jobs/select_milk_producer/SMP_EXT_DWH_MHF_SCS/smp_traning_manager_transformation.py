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
(PARTITION BY procedureid order by companyid,procedureid,
 cast(concat(year,'-',month,'-',day) as date) desc)
 as rownum,* from companyassignments) as a
where a.rownum = 1
'''
companyassignments_cleaned = spark_data_t.sparkSqlQuery(query=sql_query_clean_procedures,
                                      mapping={"companyassignments": companyassignments_ddf},
                                      transformation_ctx="clean_procedures")

sql_proce_relation='''
select p.id as procedureid,
name as procedure_name,
 companyid,
 p.year,
 p.month,
 p.day 
 from procedures  p
  inner join companyassignments_cleaned ca 
  on p.id = ca.procedureid 

'''

companyassignments_pname = spark_data_t.sparkSqlQuery(query=sql_proce_relation,
                                      mapping={"companyassignments_cleaned": companyassignments_cleaned,
                                               "procedures":procedures_ddf},
                                      transformation_ctx="merge_procedures")
sql_join_company='''select c.id as companyid,
c.name as company_name,
abbreviation, 
procedureid,
procedure_name,
ca.year,
ca.month,
ca.day
 from companies c inner
  join companyassignments_pname ca on c.id =ca.companyid '''


companyassignments_completed = spark_data_t.sparkSqlQuery(query=sql_join_company,
                                      mapping={"companyassignments_pname": companyassignments_pname,
                                               "companies":companies_ddf},
                                      transformation_ctx="join_companies")

sql_adapt_to_alchemy='''
select 
 cast(null as varchar(255)) as training_status,
procedure_name as parent,
procedure_name as activity_title,
 cast(null as varchar(255)) as activity_code,
 cast(null as varchar(255)) as activity_locale,
 cast(null as varchar(255)) as external_id,
 cast(null as varchar(255)) as facilitator_full_name,
 cast(null as varchar(255)) as facilitator_last_name,
 cast(null as varchar(255)) as facilitator_first_name,
 cast(null as varchar(255)) as facilitator_uid,
cast(trainingdate as timestamp) as training_start_date ,
cast(trainingdate as timestamp) as training_end_date,
 cast(null as DECIMAL(38,0)) as est_duration,
 cast(null as DECIMAL(38,0)) as session_duration_sec,
cast(result as DECIMAL(38,0)) as user_score,
cast(1 as DECIMAL(8,2)) as passing_score,
 cast(null as varchar(255))  as delivery_method,
cast(trainingdate as timestamp) as subscription_activation_date ,
 cast(null as DECIMAL(8,2)) as subscription_cached_percent,
 cast(null as timestamp) as subscription_cached_date ,
 cast(null as DECIMAL(38,0)) as subscription_group_key,
  cast(null as timestamp)  as subscription_start_date,
  cast(null as timestamp)  as subscription_end_date,
  cast(null as timestamp)  as subscription_credit_date ,
 cast(null as varchar(255)) as subscription_status,
 cast(null as varchar(255)) as subscription_type,
 cast(null as DECIMAL(38,0)) as goal_id,
 cast(null as varchar(255)) as lp_goal_name ,
 cast(null as varchar(255)) as lp_php_class,
 cast(null as varchar(255)) as lp_plan_type,
 cast(null as timestamp) as lp_archived,
 cast(null as varchar(255)) as lp_status ,
 cast(employeeid as DECIMAL(38,0)) as student_key,
 cast(null as DECIMAL(38,0)) as transcript_key,
 cast(null as DECIMAL(38,0)) as goal_key,
 cast(null as DECIMAL(38,0)) as subscription_key,
 cast(null as DECIMAL(38,0)) as course_req_key,
 cast(null as varchar(255)) as course_type,
  cast(null as DECIMAL(38,0)) as credit_for_goal_key,
  cast(null as DECIMAL(38,0)) as course_key,
cast(ca.procedureid as DECIMAL(38,0)) as parent_key,
 cast(null as DECIMAL(38,0)) as facilitator_student_key,
 cast(null as timestamp) as r_change_date,
 cast(null as DECIMAL(38,0)) as studentid,
 cast(null as varchar(255)) as user_id,
 cast(null as varchar(255)) as position_title,
 cast(null as timestamp) as date_of_hire,
 cast(null as timestamp) as date_of_termination,
abbreviation as user_worksite,
 cast(null as varchar(255)) as user_groups,
 cast(null as varchar(255)) as status_groups,
 cast(null as varchar(255)) as pay_type_groups,
 cast(null as varchar(255)) as time_type_groups,
 cast(null as varchar(255)) as emp_type_groups,
 cast(null as varchar(255)) as region_groups,
 cast(null as varchar(255)) as sub_region_groups,
 cast(null as varchar(255)) as div_groups,
 cast(null as varchar(255)) as buss_unit_groups,
 cast(null as varchar(255)) as dept_groups,
 cast(null as varchar(255)) as job_code_groups,
 cast(null as varchar(255)) as job_title_groups,
 cast(null as varchar(255)) as job_class_groups,
 cast(null as varchar(255)) as shift_groups,
 cast(null as varchar(255)) as dynamic_groups,
 cast(null as varchar(255)) as user_archived,
 cast(null as varchar(255)) as user_validated,
 cast(null as varchar(255)) as supervisor_full_name,
 cast(null as DECIMAL(5,2)) as pay_rate,
 cast(null as DECIMAL(38,0)) as supervisorid,
 cast(null as DECIMAL(38,0)) as supervisor_key,
 cast(null as DECIMAL(38,0)) as worksiteid,
 cast(null as DECIMAL(38,0)) as worksite_key,
 cast(null as timestamp) as s_change_date,
t.year,
t.month,
t.day from traininglog t inner join companyassignments_completed ca on t.procedureid=ca.procedureid 
'''

completed_data_transformation= spark_data_t.sparkSqlQuery(query=sql_adapt_to_alchemy,
                                      mapping={"companyassignments_completed": companyassignments_completed,
                                               "traininglog":traininglog_ddf},
                                      transformation_ctx="completed_data_transformation")

get_upload_data=GetAndUploadData(glue_job, {}, {})
get_upload_data.upload_data_one_file(completed_data_transformation,"smp/data/TrainingManager/courses_historical_compress/","ebi-pro-master-data","historical_coursers.parquet")

glue_job.job.commit()









































