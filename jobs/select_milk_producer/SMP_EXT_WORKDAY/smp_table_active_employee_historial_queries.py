import sys
from awsglue.utils import getResolvedOptions
from awsglue import DynamicFrame
import boto3
import uuid

import logging

from common.process_data.data_process import GetAndUploadData
from common.tools.data_spark import SparkDataTransformation
from common.tools.init_job import InitGlueJob

logger2 = logging.getLogger()
logger2.setLevel(logging.DEBUG)

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
# config = SparkConf()
# config.set("spark.sql.extensions","org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
# config.set("spark.sql.catalog.glue_catalog","org.apache.iceberg.spark.SparkCatalog")
# config.set("spark.sql.catalog.glue_catalog.catalog-impl","org.apache.iceberg.aws.glue.GlueCatalog")
# config.set("spark.sql.catalog.glue_catalog.io-impl","org.apache.iceberg.aws.s3.S3FileIO")
# config.set("spark.sql.catalog.glue_catalog.warehouse","file:///tmp/spark-warehouse")
# sc = SparkContext(conf=config)
job_name = args['JOB_NAME']
args = {}
args['JOB_NAME'] = job_name
glue_job = InitGlueJob(args['JOB_NAME'], args)
glueContext = glue_job.glue_context
spark = glueContext.spark_session
logger = glueContext.get_logger()
spark_data_t=SparkDataTransformation(glueContext)
# Script generated for node New hires
new_hires_table = glueContext.create_dynamic_frame.from_catalog(database="smp_workday_master",
                                                                table_name="new_hires",
                                                                transformation_ctx="new_hires_table")

# Script generated for node TerminationInvolu
termination_involuntary_table = glueContext.create_dynamic_frame.from_catalog(database="smp_workday_master",
                                                                              table_name="terminations_involuntary",
                                                                              transformation_ctx="termination_involuntary_table")

# Script generated for node Active
active_employee_table = glueContext.create_dynamic_frame.from_catalog(database="smp_workday_master",
                                                                      table_name="active_employee",
                                                                      transformation_ctx="active_employee_table")

active_employee_history_table_df = glueContext.create_data_frame.from_catalog(database="smp_workday_master",
                                                                              table_name="active_employee_history")
active_employee_history_table = DynamicFrame.fromDF(active_employee_history_table_df, glueContext,
                                                    "active_employee_history_table")

# Script generated for node termin volun
termination_voluntary_table = glueContext.create_dynamic_frame.from_catalog(database="smp_workday_master",
                                                                            table_name="terminations_voluntary",
                                                                            transformation_ctx="termination_voluntary_table")

standard_name_facilities_table = glueContext.create_dynamic_frame.from_catalog(database="smp_pro_kpis",
                                                                            table_name="standard_name_facilities",
                                                                            transformation_ctx="standard_name_facilities_table")
# Get the most recent active employee information
SqlQuery1 = '''
select company,
	employee_id,
	hire_date,
	employment_status,
	time_type,
	job_profile,
	fof_entity,
	fof_cost_center,
	cost_center,
	cost_center_classification,
	location,
	work_shift,
	cast(null as date) AS termination_date,
	'' AS reason_for_leaving,
	year,
	month,
	day
from (select row_number() over 
(PARTITION BY employee_id,hire_date order by employee_id,hire_date,
 cast(concat(year,'-',month,'-',day) as date) desc) 
 as rownum,* from active_employee_t) as a 
where a.rownum = 1;
'''
active_employee_clean = spark_data_t.sparkSqlQuery(query=SqlQuery1,
                                      mapping={"active_employee_t": active_employee_table},
                                      transformation_ctx="active_employee_clean")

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
                t.location = s.location,
                t.cost_center_classification = s.cost_center_classification,
                t.work_shift = s.work_shift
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
	active_employee_clean.cost_center_classification,
	active_employee_clean.location,
	active_employee_clean.work_shift,
	active_employee_clean.termination_date,
	active_employee_clean.reason_for_leaving,
	active_employee_clean.year,
	active_employee_clean.month,
	active_employee_clean.day from active_employee_clean left join history on active_employee_clean.employee_id = history.employee_id and
                                     active_employee_clean.hire_date = history.hire_date
where history.employee_id is null and active_employee_clean.employee_id is not null;
'''
missing_actives = spark_data_t.sparkSqlQuery(query=SqlQuery4,
                                mapping={"history": active_employee_history_table,
                                         "active_employee_clean": active_employee_clean},
                                transformation_ctx="missing_actives")

current_history_actives = spark_data_t.sparkUnion( unionType="ALL",
                                     mapping={"source1": active_employee_history_table,
                                              "source2": missing_actives},
                                     transformation_ctx="current_history_actives")

logger.info("Estoy en el primer union")
logger2.info("Estoy en el primer union sver si si")
termination_involuntary_table.printSchema()
termination_voluntary_table.printSchema()
# Script generated for node Voluntari_involun
terminations_total_table = spark_data_t.sparkUnion( unionType="ALL",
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
	new_hires.cost_center,
	new_hires.cost_center_classification,
	new_hires.facility as location,
	new_hires.work_shift,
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

missing_nh_table = spark_data_t.sparkSqlQuery(query=SqlQuery_active_vs_nh,
                                 mapping={"new_hires": new_hires_table,
                                          "ae_history": current_history_actives},
                                 transformation_ctx="missing_nh_table")
active_nh_union = spark_data_t.sparkUnion( unionType="ALL",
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
	active_nh_union.cost_center_classification,
	active_nh_union.location,
	active_nh_union.work_shift,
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

ctetime_diff = spark_data_t.sparkSqlQuery(query=query_match_hire_termin,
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

terminations_to_update = spark_data_t.sparkSqlQuery(query=terminations_to_update_query,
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

#Query verify all the terminations are related to an employee
SqlQueryVerTermin = ''' select 
t.employee_id,
t.hire_date,
t.termination_date,
t.reason_for_leaving 
from
terminations_total_table t 
left join 
glue_catalog.smp_workday_master.active_employee_history AS his
on t.employee_id = his.employee_id
and t.termination_date = his.termination_date
where his.termination_date is null and t.employee_id is not null;
 '''

terminations_not_matched = spark_data_t.sparkSqlQuery(query=SqlQueryVerTermin,
                                       mapping={"terminations_total_table": terminations_total_table},
                                       transformation_ctx="terminations_not_matched")

get_upload_data=GetAndUploadData(glue_job, {}, {})
terminations_not_matched = terminations_not_matched.coalesce(1)
get_upload_data.upload_data_one_file(terminations_not_matched,"notmached/","ebi-pro-master-data","terminations_not_matched.parquet")

#Special case that the employee is not in the active employee table and also it does not have termination date
SqlQuerySpacialCase = '''
DELETE FROM glue_catalog.smp_workday_master.active_employee_history 
WHERE concat(cast(employee_id as string),cast(hire_date as string)) IN (select concat(cast(t.employee_id as string),cast(t.hire_date as string)) from glue_catalog.smp_workday_master.active_employee_history AS t
    left join active_employee_clean_cc AS s 
    ON t.employee_id= s.employee_id
    and t.hire_date = s.hire_date
    where s.hire_date is null and t.termination_date is null);
'''

spark.sql(SqlQuerySpacialCase)

################## Change de name of the companies for the standards ones ##################
standard_name_facilities_table.toDF().createOrReplaceTempView("standard_name_facilities_view")

SqlQuery_standard_names = '''
MERGE INTO glue_catalog.smp_workday_master.active_employee_history AS t
    USING standard_name_facilities_view AS s 
    ON t.location= s.company_name
    WHEN MATCHED 
            THEN UPDATE SET 
                t.company = s.name_visual
'''

spark.sql(SqlQuery_standard_names)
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

glue_job.job.commit()
