import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrameCollection
from awsglue.dynamicframe import DynamicFrame
from awsglue import DynamicFrame
from pyspark.sql import functions as SqlFuncs


import logging

logger2 = logging.getLogger()
logger2.setLevel(logging.DEBUG)


# Script generated for node nh_miss_columns
def MyTransform(glueContext, dfc, terminated=True) -> DynamicFrameCollection:
    dfc_new = dfc.select(list(dfc.keys())[0]).toDF()
    dfc_new = dfc_new.withColumn('termination_date', SqlFuncs.lit(None))
    dfc_new = dfc_new.withColumn('tenure', SqlFuncs.lit(None))
    dfc_new = dfc_new.withColumn('reason_for_leaving', SqlFuncs.lit(''))
    if terminated:
        dfc_new = dfc_new.withColumn('employment_status', SqlFuncs.lit('Terminated'))
    else:
        dfc_new = dfc_new.withColumn('facility', SqlFuncs.lit(''))
        dfc_new = dfc_new.withColumn('supervisor', SqlFuncs.lit(''))

        dfc_new = dfc_new.withColumn('position', SqlFuncs.lit(''))
        dfc_new = dfc_new.withColumn('gender', SqlFuncs.lit(''))
        dfc_new = dfc_new.withColumn('age', SqlFuncs.lit(None))
        dfc_new = dfc_new.withColumn('race_ethnicity', SqlFuncs.lit(''))
        dfc_new = dfc_new.withColumn('flsa_status', SqlFuncs.lit(''))
    dfc_new_d = DynamicFrame.fromDF(dfc_new, glueContext, "datasource0")
    return (DynamicFrameCollection({"CustomTransform0": dfc_new_d}, glueContext))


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
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)
logger = glueContext.get_logger()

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

active_employee_history_table = glueContext.create_dynamic_frame.from_catalog(database="smp_workday_master",
                                                                         table_name="active_employee",
                                                                         transformation_ctx="active_employee_history_table")

# Script generated for node termin volun
termination_voluntary_table = glueContext.create_dynamic_frame.from_catalog(database="smp_workday_master",
                                                                              table_name="terminations_voluntary",
                                                                              transformation_ctx="termination_voluntary_table")



# Script generated for node active_employee_clean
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
	location,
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
active_employee_clean = sparkSqlQuery(glueContext, query=SqlQuery1,
                                                        mapping={"active_employee_t": active_employee_table},
                                                        transformation_ctx="active_employee_clean")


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



# Script generated for node SQL Query
SqlQuery4 = '''
update active_nh_union 
set active_nh_union.termination_date = terminations.termination_date, 
active_nh_union.reason_for_leaving = terminations.reason_for_leaving 
from active_nh_union 
inner join terminations
on active_nh_union.hire_date = terminations.hire_date and active_nh_union.employee_id = terminations.employee_id
'''
total_history_employee = sparkSqlQuery(glueContext, query=SqlQuery4,
                                           mapping={"terminations": terminations_total_table,
                                                    "active_nh_union": active_nh_union},
                                           transformation_ctx="total_history_employee")

glueContext.purge_s3_path("s3:ebi-pro-master-data/smp/data/workday/active_employee_history", options={}, transformation_ctx="")
# Script generated for node AWS Glue Data Catalog
AWSGlueDataCatalog_node1726377790217_df = total_history_employee.toDF()
AWSGlueDataCatalog_node1726377790217 = glueContext.write_data_frame.from_catalog(
    frame=AWSGlueDataCatalog_node1726377790217_df, database="smp_workday_master", table_name="active_employee_history",
    additional_options={})

job.commit()
