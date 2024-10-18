import sys
from awsglue.utils import getResolvedOptions
from awsglue import DynamicFrame
import boto3
import logging

from common.process_data.data_process import GetAndUploadData
from common.tools.init_job import InitGlueJob

logger2 = logging.getLogger()
logger2.setLevel(logging.DEBUG)


def sparkSqlQuery(glueContext, query, mapping, transformation_ctx) -> DynamicFrame:
    for alias, frame in mapping.items():
        frame.toDF().createOrReplaceTempView(alias)
    result = spark.sql(query)
    return DynamicFrame.fromDF(result, glueContext, transformation_ctx)


def sparkUnion(glueContext, unionType, mapping, transformation_ctx) -> DynamicFrame:
    for alias, frame in mapping.items():
        frame.toDF().createOrReplaceTempView(alias)
    result = spark.sql("(select * from source1) UNION " + unionType + " (select * from source2)")
    return DynamicFrame.fromDF(result, glueContext, transformation_ctx)

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
job_name = args['JOB_NAME']
args = {}
args['JOB_NAME'] = job_name
glue_job = InitGlueJob(args['JOB_NAME'], args)
glueContext = glue_job.glue_context
# config = SparkConf()
# config.set("spark.sql.extensions","org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
# config.set("spark.sql.catalog.glue_catalog","org.apache.iceberg.spark.SparkCatalog")
# config.set("spark.sql.catalog.glue_catalog.catalog-impl","org.apache.iceberg.aws.glue.GlueCatalog")
# config.set("spark.sql.catalog.glue_catalog.io-impl","org.apache.iceberg.aws.s3.S3FileIO")
# config.set("spark.sql.catalog.glue_catalog.warehouse","file:///tmp/spark-warehouse")
# sc = SparkContext(conf=config)
spark = glueContext.spark_session

# Script generated for node dm_lp_report
dm_lp_report = glueContext.create_dynamic_frame.from_catalog(database="smp_alchemy_raw",
                                                             table_name="dm_lp_report",
                                                             push_down_predicate="year='2024' and month='10' and day='17'",
                                                             transformation_ctx="dm_lp_report_table")

# Script generated for node dm_parent_detail
dm_parent_detail = glueContext.create_dynamic_frame.from_catalog(database="smp_alchemy_raw",
                                                                 table_name="dm_parent_detail",
                                                                 push_down_predicate="year='2024' and month='10' and day='17'",
                                                                 transformation_ctx="dm_parent_detail_table")

# Script generated for node dm_student_detail
dm_student_detail = glueContext.create_dynamic_frame.from_catalog(database="smp_alchemy_raw",
                                                                  table_name="dm_student_detail",
                                                                  push_down_predicate="year='2024' and month='10' and day='17'",
                                                                  transformation_ctx="dm_student_detail_table")

courses_historical_table_df = glueContext.create_dynamic_frame.from_catalog(database="smp_alchemy_master",
                                                                            table_name="courses_historical",
                                                                            transformation_ctx="dm_student_detail_table")
print("antes de query")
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
historical_data_today = sparkSqlQuery(glueContext, query=SqlQuery1,
                                      mapping={"dm_lp_report": dm_lp_report,
                                               "dm_parent_detail": dm_parent_detail,
                                               "dm_student_detail": dm_student_detail
                                               },
                                      transformation_ctx="kpi_table")

print("despues de query")
df_spark = historical_data_today.toDF()

print(f"antes de year month day")
year = df_spark.select("year").first()['year']
month = df_spark.select("month").first()['month']
day = df_spark.select("day").first()['day']

print(f"los datos son: {year} {month} {day}")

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
print(f"el prefix n: {prefix}")
pages = paginator.paginate(Bucket=bucket_data['bucket_name'], Prefix=prefix)
is_empty = True
for page in pages:
    if 'Contents' in page:
        is_empty = False
        break
print(f"el empty n: {is_empty}")
if not is_empty:
    raise Exception(f"The {prefix} is not empty please remove files and try again")

sql_set_prev_date = '''
SELECT COALESCE(MAX(r_change_date), cast('1980-01-01' as timestamp)) last_previous_date FROM courses_historical_table_df; 
'''
last_previous_date_dfg = sparkSqlQuery(glueContext, query=sql_set_prev_date,
                                       mapping={"courses_historical_table_df": courses_historical_table_df},
                                       transformation_ctx="last_previous_date_dfg_table")

last_previous_date_val = last_previous_date_dfg.toDF().iloc[0]['last_previous_date']

sql_data_to_updated = f'''
SELECT * FROM historical_data_today WHERE r_change_date > cast('{last_previous_date_val}' as date); 
'''

report_data_update_table = sparkSqlQuery(glueContext, query=sql_data_to_updated,
                                         mapping={"historical_data_today": historical_data_today},
                                         transformation_ctx="sql_data_to_updated_table")

##################################3


sql_set_prev_date_st = '''
SELECT COALESCE(MAX(s_change_date), cast('1980-01-01' as timestamp)) last_previous_date FROM courses_historical_table_df; 
'''
last_previous_date_student = sparkSqlQuery(glueContext, query=sql_set_prev_date_st,
                                           mapping={"courses_historical_table_df": courses_historical_table_df},
                                           transformation_ctx="last_previous_date_student_table")

last_previous_date_student_val = last_previous_date_student.toDF().iloc[0]['last_previous_date']

sql_data_to_updated_student = f'''
SELECT * FROM historical_data_today WHERE s_change_date > cast('{last_previous_date_student_val}' as date); 
'''

report_data_update_student_table = sparkSqlQuery(glueContext, query=sql_data_to_updated_student,
                                                 mapping={"historical_data_today": historical_data_today},
                                                 transformation_ctx="sql_data_to_updated_student_table")

# Script generated for node Union
data_union_update = sparkUnion(glueContext, unionType="DISTINCT", mapping={"source1": report_data_update_table,
                                                                           "source2": report_data_update_student_table},
                               transformation_ctx="data_union_update")

data_process_obj = GetAndUploadData(glue_job, bucket_data, origen_source)

data_union_update = data_union_update.coalesce(1)
data_process_obj.upload_data(data_union_update)

print(f"despues de raise: {is_empty}")
origen_source = {"table_name": "courses_historical"}
data_process_obj = GetAndUploadData(glue_job, bucket_data, origen_source)
print(f"despues de upload")
GetAndUploadData.delete_info_s3("ebi-pro-master-data", "smp/data/alchemy/courses_historical")
print(f"despues de delete")
data_process_obj.upload_data(historical_data_today)
print(f"despues de today info")
glue_job.job.commit()