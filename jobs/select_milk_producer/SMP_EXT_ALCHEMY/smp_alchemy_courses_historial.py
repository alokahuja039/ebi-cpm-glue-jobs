import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.conf import SparkConf
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrameCollection
from awsglue.dynamicframe import DynamicFrame
from awsglue import DynamicFrame
from pyspark.sql import functions as SqlFuncs
import boto3
import uuid

import logging

from common.process_data.data_process import GetAndUploadData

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
# config = SparkConf()
# config.set("spark.sql.extensions","org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
# config.set("spark.sql.catalog.glue_catalog","org.apache.iceberg.spark.SparkCatalog")
# config.set("spark.sql.catalog.glue_catalog.catalog-impl","org.apache.iceberg.aws.glue.GlueCatalog")
# config.set("spark.sql.catalog.glue_catalog.io-impl","org.apache.iceberg.aws.s3.S3FileIO")
# config.set("spark.sql.catalog.glue_catalog.warehouse","file:///tmp/spark-warehouse")
# sc = SparkContext(conf=config)
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)
logger = glueContext.get_logger()

# Script generated for node dm_lp_report
dm_lp_report = glueContext.create_dynamic_frame.from_catalog(database="smp_alchemy_raw",
                                                             table_name="dm_lp_report_test",
                                                             transformation_ctx="dm_lp_report_table")

# Script generated for node dm_parent_detail
dm_parent_detail = glueContext.create_dynamic_frame.from_catalog(database="smp_alchemy_raw",
                                                                 table_name="dm_parent_detail_test",
                                                                 transformation_ctx="dm_parent_detail_table")

# Script generated for node dm_student_detail
dm_student_detail = glueContext.create_dynamic_frame.from_catalog(database="smp_alchemy_raw",
                                                                  table_name="dm_student_detail_test",
                                                                  transformation_ctx="dm_student_detail_table")

courses_historical_table_df = glueContext.create_dynamic_frame.from_catalog(database="smp_alchemy_raw",
                                                                            table_name="courses_historical",
                                                                            transformation_ctx="dm_student_detail_table")

# Script generated for node active_employee_clean
SqlQuery1 = '''
select 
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
parent_key,
facilitator_student_key,
change_date as r_change_date,
year,
month,
day,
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




GetAndUploadData.delete_info_s3("ebi-pro-master-data", "/smp/data/alchemy/courses_historical")

active_employee_clean.toDF().createOrReplaceTempView("active_employee_clean_cc")
SqlQueryUpdateCC = '''
MERGE INTO glue_catalog.smp_workday_master.active_employee_history AS t
    USING active_employee_clean_cc AS s 
    ON t.employee_id= s.employee_id
    and t.hire_date = s.hire_date
    WHEN MATCHED 
            THEN UPDATE SET 
                t.company = s.company,
                t.cost_center = s.cost_center,
                t.location = s.location
'''

spark.sql(SqlQueryUpdateCC)

SqlQuery4 = '''
select active_employee_clean.company,
	active_employee_clean.employee_id,
	active_employee_clean.hire_date,
	active_employee_clean.employment_status,
	active_employee_clean.time_type,
	active_employee_clean.job_profile,
	active_employee_clean.fof_entity,
	active_employee_clean.fof_cost_center,
	active_employee_clean.cost_center,
	active_employee_clean.location,
	active_employee_clean.termination_date,
	active_employee_clean.reason_for_leaving,
	active_employee_clean.year,
	active_employee_clean.month,
	active_employee_clean.day from active_employee_clean left join history on active_employee_clean.employee_id = history.employee_id and
                                     active_employee_clean.hire_date = history.hire_date
where history.employee_id is null and active_employee_clean.employee_id is not null;
'''
missing_actives = sparkSqlQuery(glueContext, query=SqlQuery4,
                                mapping={"history": active_employee_history_table,
                                         "active_employee_clean": active_employee_clean},
                                transformation_ctx="missing_actives")

current_history_actives = sparkUnion(glueContext, unionType="ALL",
                                     mapping={"source1": active_employee_history_table,
                                              "source2": missing_actives},
                                     transformation_ctx="terminations_total_table")

logger.info("Estoy en el primer union")
logger2.info("Estoy en el primer union sver si si")
termination_involuntary_table.printSchema()
termination_voluntary_table.printSchema()
# Script generated for node Voluntari_involun
terminations_total_table = sparkUnion(glueContext, unionType="ALL",
                                      mapping={"source1": termination_involuntary_table,
                                               "source2": termination_voluntary_table},
                                      transformation_ctx="terminations_total_table")

SqlQuery_active_vs_nh = '''
select cpn as company,
	new_hires.employee_id,
	new_hires.hire_date,
	'Terminated' as employment_status,
	new_hires.time_type,
	new_hires.position as job_profile,
	'' as fof_entity,
	'' as fof_cost_center,
	'' as cost_center,
	new_hires.facility as location,
	cast(null as date) AS termination_date,
	'' AS reason_for_leaving,
	new_hires.year,
	new_hires.month,
	new_hires.day
from new_hires
         left join (select distinct company as cpn, location from ae_history where company is not null) cmp
                   on new_hires.facility = cmp.location
         left join ae_history on new_hires.employee_id = ae_history.employee_id and
                                     new_hires.hire_date = ae_history.hire_date
where ae_history.employee_id is null and new_hires.employee_id is not null;
'''

missing_nh_table = sparkSqlQuery(glueContext, query=SqlQuery_active_vs_nh,
                                 mapping={"new_hires": new_hires_table,
                                          "ae_history": current_history_actives},
                                 transformation_ctx="missing_nh_table")
active_nh_union = sparkUnion(glueContext, unionType="ALL",
                             mapping={
                                 "source1": missing_nh_table,
                                 "source2": current_history_actives},
                             transformation_ctx="active_nh_union")

query_match_hire_termin = '''
select active_nh_union.company,
	active_nh_union.employee_id,
	active_nh_union.hire_date,
	'Terminated' as employment_status,
	active_nh_union.time_type,
	active_nh_union.job_profile,
	active_nh_union.fof_entity,
	active_nh_union.fof_cost_center,
	active_nh_union.cost_center,
	active_nh_union.location,
	i.termination_date,
	i.reason_for_leaving,
	DATEDIFF(day,active_nh_union.hire_date,i.termination_date) time_diff,
	active_nh_union.year,
	active_nh_union.month,
	active_nh_union.day 
	from active_nh_union
	left join (select * from terminations_total_table) i
	on active_nh_union.employee_id=i.employee_id
	and active_nh_union.hire_date<=i.termination_date
	where active_nh_union.termination_date is null;

'''

ctetime_diff = sparkSqlQuery(glueContext, query=query_match_hire_termin,
                             mapping={"active_nh_union": active_nh_union,
                                      "terminations_total_table": terminations_total_table},
                             transformation_ctx="ctetime_diff")
terminations_to_update_query = '''
select t.employee_id,t.hire_date,t.employment_status,t.termination_date,t.reason_for_leaving from ctetime_diff t
 inner join (select employee_id, hire_date,min(time_diff) min_time_diff
from ctetime_diff where time_diff is not null
group by company,employee_id,hire_date) as m
on t.employee_id = m.employee_id
and t.hire_date = m.hire_date
and t.time_diff = m.min_time_diff
'''

terminations_to_update = sparkSqlQuery(glueContext, query=terminations_to_update_query,
                                       mapping={"ctetime_diff": ctetime_diff},
                                       transformation_ctx="terminations_to_update_query")

# Script generated for node SQL Query
active_nh_union.toDF().createOrReplaceTempView("input_table")
SqlQuery4 = '''
MERGE INTO glue_catalog.smp_workday_master.active_employee_history AS t
    USING input_table AS s 
    ON t.employee_id= s.employee_id
    and t.hire_date = s.hire_date
    WHEN NOT MATCHED THEN INSERT * ;
'''

spark.sql(SqlQuery4)

terminations_to_update.toDF().createOrReplaceTempView("terminations_total_table_view")
SqlQuery4 = '''
MERGE INTO glue_catalog.smp_workday_master.active_employee_history AS t
    USING terminations_total_table_view AS s 
    ON t.employee_id= s.employee_id
    and t.hire_date = s.hire_date
    WHEN MATCHED 
            THEN UPDATE SET 
                t.termination_date = s.termination_date,
                t.reason_for_leaving = s.reason_for_leaving,
                                t.employment_status = s.employment_status
'''

spark.sql(SqlQuery4)

################## Creation of a unique parquet file ##################

active_employee_history_table_df = glueContext.create_data_frame.from_catalog(database="smp_workday_master",
                                                                              table_name="active_employee_history")

active_employee_history_table = DynamicFrame.fromDF(active_employee_history_table_df, glueContext,
                                                    "active_employee_history_table")

active_employee_history_table = active_employee_history_table.coalesce(1)

path_full_data = "s3://ebi-pro-master-data/smp/data/workday/active_employee_compress"
glueContext.write_dynamic_frame.from_options(frame=active_employee_history_table, connection_type="s3",
                                             format="glueparquet", connection_options={"path": path_full_data},
                                             format_options={"compression": "snappy"},
                                             transformation_ctx=f"AmazonS3_node{uuid.uuid4()}")

logger.info("Unique parquet file successfully created.")

bucket = "ebi-pro-master-data"
prefix_full_data = "smp/data/workday/active_employee_compress"
main_parquet_file_key = 'smp/data/workday/active_employee_compress/active_employee_full_data.parquet'

client = boto3.client('s3')
paginator = client.get_paginator('list_objects_v2')
pages = paginator.paginate(Bucket=bucket, Prefix=prefix_full_data)

particulars = []
for page in pages:
    if 'Contents' in page:
        names = page['Contents']
        particulars += [name['Key'] for name in names if 'part-block' in name['Key']]
    else:
        logger.info("The folder doesn't contain a partition parquet file.")

if len(particulars) == 1:
    client.delete_object(Bucket=bucket, Key=main_parquet_file_key)
    client.copy_object(Bucket=bucket, CopySource=bucket + "/" + particulars[0], Key=main_parquet_file_key)
    client.delete_object(Bucket=bucket, Key=particulars[0])
    logger.info("Parquet file successfully renamed.")
else:
    logger.info("More than one partition parquet file.")

job.commit()
