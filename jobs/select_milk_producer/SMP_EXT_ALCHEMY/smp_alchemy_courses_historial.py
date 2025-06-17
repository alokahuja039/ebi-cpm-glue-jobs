import sys
from awsglue.utils import getResolvedOptions
import boto3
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

spark_data_t=SparkDataTransformation(glueContext)

# Script generated for node dm_lp_report
dm_lp_report = glueContext.create_dynamic_frame.from_catalog(database="smp_alchemy_master",
                                                             table_name="dm_lp_report",
                                                             transformation_ctx="dm_lp_report_table")

# Script generated for node dm_parent_detail
dm_parent_detail = glueContext.create_dynamic_frame.from_catalog(database="smp_alchemy_master",
                                                                 table_name="dm_parent_detail",
                                                                 transformation_ctx="dm_parent_detail_table")

# Script generated for node dm_student_detail
dm_student_detail = glueContext.create_dynamic_frame.from_catalog(database="smp_alchemy_master",
                                                                  table_name="dm_student_detail",
                                                                  transformation_ctx="dm_student_detail_table")

courses_historical_table_df = glueContext.create_dynamic_frame.from_catalog(database="smp_alchemy_master",
                                                                            table_name="courses_historical",
                                                                       transformation_ctx="dm_student_detail_table")

standard_name_facilities_table = glueContext.create_dynamic_frame.from_catalog(database="smp_pro_kpis",
                                                                            table_name="standard_name_facilities",
                                                                            transformation_ctx="standard_name_facilities_table")

sql_clean_lp_report ='''select *
from (select row_number() over
(PARTITION BY activity_title, training_start_date, student_key, parent_key order by activity_title, training_start_date, student_key, parent_key,
 cast(concat(year,'-',month,'-',day) as date) desc)
 as rownum,* from dm_lp_report) as a
where a.rownum = 1 and training_start_date is not null'''


dm_lp_report = spark_data_t.sparkSqlQuery(query=sql_clean_lp_report,
                                      mapping={"dm_lp_report": dm_lp_report
                                               },
                                      transformation_ctx="dm_lp_report_clean_table")

# Script generated for node active_employee_clean
SqlQuery1 = '''
SELECT 
training_status,
parent,
activity_title,
activity_code,
activity_locale,
external_id,
facilitator_full_name,
facilitator_last_name,
facilitator_first_name,
facilitator_uid,
training_start_date,
training_end_date,
est_duration,
session_duration_sec,
user_score,
passing_score,
delivery_method,
subscription_activation_date,
subscription_cached_percent,
subscription_cached_date,
subscription_group_key,
subscription_start_date,
subscription_end_date,
subscription_credit_date,
subscription_status,
subscription_type,
goal_id,
lp_goal_name,
lp_php_class,
lp_plan_type,
lp_archived,
lp_status,
a.student_key,
transcript_key,
goal_key,
subscription_key,
course_req_key,
course_type,
credit_for_goal_key,
course_key,
a.parent_key,
facilitator_student_key,
r_change_date,
studentid,
user_id,
position_title,
date_of_hire,
date_of_termination,
user_worksite,
user_groups,
status_groups,
pay_type_groups,
time_type_groups,
emp_type_groups,
region_groups,
sub_region_groups,
div_groups,
buss_unit_groups,
dept_groups,
job_code_groups,
job_title_groups,
job_class_groups,
shift_groups,
dynamic_groups,
user_archived,
user_validated,
supervisor_full_name,
pay_rate,
supervisorid,
supervisor_key,
worksiteid,
worksite_key,
s.change_date as s_change_date,
a.year,
a.month,
a.day FROM (select 
training_status,
parent,
activity_title,
activity_code,
activity_locale,
external_id,
facilitator_full_name,
facilitator_last_name,
facilitator_first_name,
facilitator_uid,
training_start_date,
training_end_date,
est_duration,
session_duration_sec,
user_score,
passing_score,
delivery_method,
subscription_activation_date,
subscription_cached_percent,
subscription_cached_date,
subscription_group_key,
subscription_start_date,
subscription_end_date,
subscription_credit_date,
subscription_status,
subscription_type,
goal_id,
lp_goal_name,
lp_php_class,
lp_plan_type,
lp_archived,
lp_status,
r.student_key,
transcript_key,
goal_key,
subscription_key,
course_req_key,
course_type,
credit_for_goal_key,
course_key,
r.parent_key,
facilitator_student_key,
r.change_date as r_change_date,
r.year,
r.month,
r.day
from dm_lp_report r 
left join dm_parent_detail p 
on p.parent_key=r.parent_key) as a
left join dm_student_detail s 
on a.student_key=s.student_key
'''
historical_data_today = spark_data_t.sparkSqlQuery(query=SqlQuery1,
                                      mapping={"dm_lp_report": dm_lp_report,
                                               "dm_parent_detail": dm_parent_detail,
                                               "dm_student_detail": dm_student_detail
                                               },
                                      transformation_ctx="kpi_table")


df_spark = historical_data_today.toDF()


year = df_spark.select("year").first()['year']
month = df_spark.select("month").first()['month']
day = df_spark.select("day").first()['day']



bucket_data = {"bucket_name": "ebi-pro-master-data", "client_id": "smp/data", "database": "alchemy"}

origen_source = {"table_name": "courses_historical_updates"}
glue_job.args['schema'] = {}
glue_job.args['schema']['partition'] = [
    "year",
    "month",
    "day"
]


client = boto3.client('s3')
paginator = client.get_paginator('list_objects_v2')
prefix=f"{bucket_data['client_id']}/{bucket_data['database']}/{origen_source['table_name']}/year={year}/month={month}/day={day}/"

pages = paginator.paginate(Bucket=bucket_data['bucket_name'], Prefix=prefix)
is_empty = True
for page in pages:
    if 'Contents' in page:
        is_empty = False
        break

if not is_empty:
    raise Exception(f"The {prefix} is not empty please remove files and try again")
historical_count = courses_historical_table_df.count()
last_previous_date_val = '1980-01-01'
if historical_count>0:
    sql_set_prev_date = '''
    SELECT COALESCE(MAX(r_change_date), cast('1980-01-01' as timestamp)) last_previous_date FROM courses_historical_table_df; 
    '''
    last_previous_date_dfg = spark_data_t.sparkSqlQuery(query=sql_set_prev_date,
                                           mapping={"courses_historical_table_df": courses_historical_table_df},
                                           transformation_ctx="last_previous_date_dfg_table")

    last_previous_date_val = last_previous_date_dfg.toDF().select("last_previous_date").first()['last_previous_date']

sql_data_to_updated = f'''
SELECT * FROM historical_data_today WHERE r_change_date > cast('{last_previous_date_val}' as date); 
'''

report_data_update_table = spark_data_t.sparkSqlQuery(query=sql_data_to_updated,
                                         mapping={"historical_data_today": historical_data_today},
                                         transformation_ctx="sql_data_to_updated_table")

##################################3

last_previous_date_student_val = '1980-01-01'
if historical_count>0:
    sql_set_prev_date_st = '''
    SELECT COALESCE(MAX(s_change_date), cast('1980-01-01' as timestamp)) last_previous_date FROM courses_historical_table_df; 
    '''
    last_previous_date_student = spark_data_t.sparkSqlQuery(query=sql_set_prev_date_st,
                                               mapping={"courses_historical_table_df": courses_historical_table_df},
                                               transformation_ctx="last_previous_date_student_table")

    last_previous_date_student_val = last_previous_date_student.toDF().select("last_previous_date").first()['last_previous_date']

sql_data_to_updated_student = f'''
SELECT * FROM historical_data_today WHERE s_change_date > cast('{last_previous_date_student_val}' as date); 
'''

report_data_update_student_table = spark_data_t.sparkSqlQuery(query=sql_data_to_updated_student,
                                                 mapping={"historical_data_today": historical_data_today},
                                                 transformation_ctx="sql_data_to_updated_student_table")

# Script generated for node Union
data_union_update = spark_data_t.sparkUnion(unionType="DISTINCT", mapping={"source1": report_data_update_table,
                                                                           "source2": report_data_update_student_table},
                               transformation_ctx="data_union_update")

data_union_update_cleaned=f'''
select                                                                                                     
parent,                                                                                  
activity_title,                                                                          
training_start_date ,                                                   
training_end_date,                                                      
user_score,                                                               
passing_score,                                                                  
subscription_activation_date ,                                          
subscription_start_date,                                               
cast(student_key as varchar(255)) as student_key,                                                           
parent_key,                                                       
date_of_hire,                                                                   
date_of_termination,                                                            
name_visual as company,                                                                            
s_change_date,                                                                  
year,                                                                                                    
month,                                                                                                   
day
from
data_union_update
    left join standard_name_facilities on company_name = user_worksite
'''



data_union_update = spark_data_t.sparkSqlQuery(query=data_union_update_cleaned,
                                                 mapping={"data_union_update": data_union_update,
                                                          "standard_name_facilities":standard_name_facilities_table},
                                                 transformation_ctx="data_union_update_cleaned")


data_process_obj = GetAndUploadData(glue_job, bucket_data, origen_source)

data_union_update = data_union_update.coalesce(1)

data_process_obj.upload_data_one_file(data_union_update,prefix,bucket_data['bucket_name'],"historical_coursers_delta.parquet")


origen_source = {"table_name": "courses_historical"}
data_process_obj = GetAndUploadData(glue_job, bucket_data, origen_source)

GetAndUploadData.delete_info_s3("ebi-pro-master-data", "smp/data/alchemy/courses_historical/")

data_process_obj.upload_data(historical_data_today)


historical_data_today_clean=f'''
select                                                                                                     
parent,                                                                                  
activity_title,                                                                          
training_start_date ,                                                   
training_end_date,                                                      
user_score,                                                               
passing_score,                                                                  
subscription_activation_date ,                                          
subscription_start_date,                                               
cast(student_key as varchar(255)) as student_key,                                                           
parent_key,                                                       
date_of_hire,                                                                   
date_of_termination,                                                            
name_visual as company,                                                                             
s_change_date,                                                                  
year,                                                                                                    
month,                                                                                                   
day
from
historical_data_today
    left join standard_name_facilities on company_name = user_worksite
'''

historical_data_today = spark_data_t.sparkSqlQuery(query=historical_data_today_clean,
                                                 mapping={"historical_data_today": historical_data_today,
                                                          "standard_name_facilities":standard_name_facilities_table},
                                                 transformation_ctx="historical_data_today_clean")

historical_data_today_compress = historical_data_today.coalesce(1)

get_upload_data=GetAndUploadData(glue_job, {}, {})

get_upload_data.upload_data_one_file(historical_data_today_compress,"smp/data/alchemy/courses_historical_compress/","ebi-pro-master-data","historical_coursers.parquet")

glue_job.job.commit()
