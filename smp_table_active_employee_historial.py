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
Newhires_node1726354955274 = glueContext.create_dynamic_frame.from_catalog(database="smp_workday_master",
                                                                           table_name="new_hires",
                                                                           transformation_ctx="Newhires_node1726354955274")

# Script generated for node TerminationInvolu
TerminationInvolu_node1726355529088 = glueContext.create_dynamic_frame.from_catalog(database="smp_workday_master",
                                                                                    table_name="terminations_involuntary",
                                                                                    transformation_ctx="TerminationInvolu_node1726355529088")

# Script generated for node Active
Active_node1726267130545 = glueContext.create_dynamic_frame.from_catalog(database="smp_workday_master",
                                                                         table_name="active_employee",
                                                                         transformation_ctx="Active_node1726267130545")

# Script generated for node termin volun
terminvolun_node1726373952008 = glueContext.create_dynamic_frame.from_catalog(database="smp_workday_master",
                                                                              table_name="terminations_voluntary",
                                                                              transformation_ctx="terminvolun_node1726373952008")

# Script generated for node Renamed keys for new hires
Renamedkeysfornewhires_node1726355318546 = ApplyMapping.apply(frame=Newhires_node1726354955274, mappings=[
    ("employee_id", "long", "nh_employee_id", "long"), ("hire_date", "date", "nh_hire_date", "date"),
    ("facility", "string", "nh_facility", "string"), ("supervisor", "string", "nh_supervisor", "string"),
    ("position", "string", "nh_position", "string"), ("gender", "string", "nh_gender", "string"),
    ("age", "int", "nh_age", "int"), ("race_ethnicity", "string", "nh_race_ethnicity", "string"),
    ("flsa_status", "string", "nh_flsa_status", "string"), ("time_type", "string", "nh_time_type", "string"),
    ("year", "string", "nh_year", "string"), ("month", "string", "nh_month", "string"),
    ("day", "string", "nh_day", "string")], transformation_ctx="Renamedkeysfornewhires_node1726355318546")

# Script generated for node active_employee_clean
SqlQuery1 = '''
select * from (select row_number() over (PARTITION BY employee_id,hire_date order by employee_id,hire_date, cast(concat(year,'-',month,'-',day) as date) desc) as rownum,* from myDataSource) as a where a.rownum = 1;
'''
active_employee_clean_node1726354590387 = sparkSqlQuery(glueContext, query=SqlQuery1,
                                                        mapping={"myDataSource": Active_node1726267130545},
                                                        transformation_ctx="active_employee_clean_node1726354590387")
logger.info("Estoy en el primer union")
logger2.info("Estoy en el primer union sver si si")
TerminationInvolu_node1726355529088.printSchema()
terminvolun_node1726373952008.printSchema()
# Script generated for node Voluntari_involun
Voluntari_involun_node1726374022491 = sparkUnion(glueContext, unionType="ALL",
                                                 mapping={"source1": TerminationInvolu_node1726355529088,
                                                          "source2": terminvolun_node1726373952008},
                                                 transformation_ctx="Voluntari_involun_node1726374022491")

# Script generated for node remove_rownum
remove_rownum_node1726364208825 = ApplyMapping.apply(frame=active_employee_clean_node1726354590387,
                                                     mappings=[("company", "string", "company", "string"),
                                                               ("employee_id", "bigint", "employee_id", "long"),
                                                               ("hire_date", "date", "hire_date", "date"),
                                                               (
                                                                   "employment_status", "string", "employment_status",
                                                                   "string"),
                                                               ("time_type", "string", "time_type", "string"),
                                                               ("job_profile", "string", "job_profile", "string"),
                                                               ("fof_entity", "string", "fof_entity", "string"), (
                                                                   "fof_cost_center", "string", "fof_cost_center",
                                                                   "string"),
                                                               ("cost_center", "string", "cost_center", "string"),
                                                               ("location", "string", "location", "string"),
                                                               ("year", "string", "year", "string"),
                                                               ("month", "string", "month", "string"),
                                                               ("day", "string", "day", "string")],
                                                     transformation_ctx="remove_rownum_node1726364208825")

# Script generated for node Renamed keys TI
RenamedkeysTI_node1726358253119 = ApplyMapping.apply(frame=Voluntari_involun_node1726374022491,
                                                     mappings=[("employee_id", "long", "ti_employee_id", "long"), (
                                                         "termination_date", "date", "ti_termination_date", "date"),
                                                               ("facility", "string", "ti_facility", "string"),
                                                               ("supervisor", "string", "ti_supervisor", "string"),
                                                               ("tenure", "double", "tenure", "float"), (
                                                                   "reason_for_leaving", "string",
                                                                   "ti_reason_for_leaving",
                                                                   "string"),
                                                               ("position", "string", "ti_position", "string"),
                                                               ("gender", "string", "ti_gender", "string"),
                                                               ("age", "int", "ti_age", "int"), (
                                                                   "race_ethnicity", "string", "ti_race_ethnicity",
                                                                   "string"),
                                                               ("flsa_status", "string", "ti_flsa_status", "string"),
                                                               ("time_type", "string", "ti_time_type", "string"),
                                                               ("hire_date", "date", "ti_hire_date", "date"),
                                                               ("year", "string", "ti_year", "string"),
                                                               ("month", "string", "ti_month", "string"),
                                                               ("day", "string", "ti_day", "string")],
                                                     transformation_ctx="RenamedkeysTI_node1726358253119")

# Script generated for node join_active_hist_new_hire
remove_rownum_node1726364208825DF = remove_rownum_node1726364208825.toDF()
Renamedkeysfornewhires_node1726355318546DF = Renamedkeysfornewhires_node1726355318546.toDF()
join_active_hist_new_hire_node1726355289054 = DynamicFrame.fromDF(
    remove_rownum_node1726364208825DF.join(Renamedkeysfornewhires_node1726355318546DF, (
            remove_rownum_node1726364208825DF['employee_id'] == Renamedkeysfornewhires_node1726355318546DF[
        'nh_employee_id']) & (remove_rownum_node1726364208825DF['hire_date'] ==
                              Renamedkeysfornewhires_node1726355318546DF['nh_hire_date']), "right"), glueContext,
    "join_active_hist_new_hire_node1726355289054")

# Script generated for node New hires missin in active
SqlQuery0 = '''
select *
from new_hires_filtered
         left join (select distinct company as cpn, location from activeEmployee) cmp
                   on new_hires_filtered.nh_facility = cmp.location
         left join activeEmployee on new_hires_filtered.nh_employee_id = activeEmployee.employee_id and
                                     new_hires_filtered.nh_hire_date = activeEmployee.hire_date
where employee_id is null;
'''
Newhiresmissininactive_node1726355706777 = sparkSqlQuery(glueContext, query=SqlQuery0,
                                                         mapping={"activeEmployee": remove_rownum_node1726364208825,
                                                                  "new_hires_filtered": Renamedkeysfornewhires_node1726355318546},
                                                         transformation_ctx="Newhiresmissininactive_node1726355706777")

# Script generated for node TerminIn missings
remove_rownum_node1726364208825DF = remove_rownum_node1726364208825.toDF()
RenamedkeysTI_node1726358253119DF = RenamedkeysTI_node1726358253119.toDF()
TerminInmissings_node1726358212959 = DynamicFrame.fromDF(
    remove_rownum_node1726364208825DF.join(RenamedkeysTI_node1726358253119DF, (
            remove_rownum_node1726364208825DF['employee_id'] == RenamedkeysTI_node1726358253119DF[
        'ti_employee_id']) & (remove_rownum_node1726364208825DF['hire_date'] == RenamedkeysTI_node1726358253119DF[
        'ti_hire_date']), "right"), glueContext, "TerminInmissings_node1726358212959")

# Script generated for node SQL Query
SqlQuery2 = '''
select * from myDataSource where employee_id is null
'''
SQLQuery_node1726368437940 = sparkSqlQuery(glueContext, query=SqlQuery2,
                                           mapping={"myDataSource": join_active_hist_new_hire_node1726355289054},
                                           transformation_ctx="SQLQuery_node1726368437940")

# Script generated for node nh_ch_schema_jonned
nh_ch_schema_jonned_node1726369194068 = ApplyMapping.apply(frame=Newhiresmissininactive_node1726355706777,
                                                           mappings=[("cpn", "string", "company", "string"),
                                                                     (
                                                                     "nh_employee_id", "long", "employee_id", "bigint"),
                                                                     ("nh_hire_date", "date", "hire_date", "date"),

                                                                     ("nh_time_type", "string", "time_type", "string"),
                                                                     ("job_profile", "string", "job_profile", "string"),
                                                                     ("fof_entity", "string", "fof_entity", "string"),
                                                                     ("fof_cost_center", "string", "fof_cost_center",
                                                                      "string"),
                                                                     ("cost_center", "string", "cost_center", "string"),
                                                                     ("location", "string", "location", "string"),

                                                                     ("nh_facility", "string", "facility", "string"),
                                                                     (
                                                                     "nh_supervisor", "string", "supervisor", "string"),

                                                                     ("nh_position", "string", "position", "string"),
                                                                     ("nh_gender", "string", "gender", "string"),
                                                                     ("nh_age", "int", "age", "int"),
                                                                     ("nh_race_ethnicity", "string", "race_ethnicity",
                                                                      "string"),
                                                                     ("nh_flsa_status", "string", "flsa_status",
                                                                      "string"),
                                                                     ("nh_year", "string", "year", "string"),
                                                                     ("nh_month", "string", "month", "string"),
                                                                     ("nh_day", "string", "day", "string"), ],
                                                           transformation_ctx="nh_ch_schema_jonned_node1726369194068")

# Script generated for node nh_miss_columns
nh_miss_columns_node1726368799923 = MyTransform(glueContext, DynamicFrameCollection(
    {"nh_ch_schema_jonned_node1726369194068": nh_ch_schema_jonned_node1726369194068}, glueContext))
nh_miss_columns_node1726368799923 = DynamicFrame.fromDF(
    nh_miss_columns_node1726368799923.select(list(nh_miss_columns_node1726368799923.keys())[0]).toDF(), glueContext,
    "nh_miss_columns_node1726368799923")
# Script generated for node get_df_nh
SqlQuery3 = '''
select * from myDataSource
'''
get_df_nh_node1726372806373 = sparkSqlQuery(glueContext, query=SqlQuery3,
                                            mapping={"myDataSource": nh_miss_columns_node1726368799923},
                                            transformation_ctx="get_df_nh_node1726372806373")

get_df_nh_node1726372806373 = ApplyMapping.apply(frame=get_df_nh_node1726372806373,
                                                 mappings=[("cpn", "string", "company", "string"),
                                                           ("employee_id", "long", "employee_id", "bigint"),
                                                           ("hire_date", "date", "hire_date", "date"),
                                                           (
                                                               "employment_status", "string", "employment_status",
                                                               "string"),
                                                           ("time_type", "string", "time_type", "string"),
                                                           ("job_profile", "string", "job_profile", "string"),
                                                           ("fof_entity", "string", "fof_entity", "string"),
                                                           ("fof_cost_center", "string", "fof_cost_center", "string"),
                                                           ("cost_center", "string", "cost_center", "string"),
                                                           ("location", "string", "location", "string"),
                                                           (
                                                               "termination_date", "null", "ti_termination_date",
                                                               "date"),
                                                           ("facility", "string", "facility", "string"),
                                                           ("supervisor", "string", "supervisor", "string"),
                                                           ("tenure", "null", "tenure", "float"),
                                                               (
                                                               "reason_for_leaving", "string",
                                                               "ti_reason_for_leaving",
                                                               "string"),
                                                           ("position", "string", "position", "string"),
                                                           ("gender", "string", "gender", "string"),
                                                           ("age", "int", "age", "int"),
                                                           ("race_ethnicity", "string", "race_ethnicity", "string"),
                                                           ("flsa_status", "string", "flsa_status", "string"),
                                                           ("year", "string", "year", "string"),
                                                           ("month", "string", "month", "string"),
                                                           ("day", "string", "day", "string"), ],
                                                 transformation_ctx="get_df_nh_node1726372806373")
# Script generated for node Drop Duplicates nh
DropDuplicatesnh_node1726373714238 = DynamicFrame.fromDF(
    get_df_nh_node1726372806373.toDF().dropDuplicates(), glueContext, "DropDuplicatesnh_node1726373714238")

actives_tranform_miss_columns_node1726368799923 = MyTransform(glueContext, DynamicFrameCollection(
    {"actives_tranform_miss_columns_node1726368799923": remove_rownum_node1726364208825}, glueContext), False)
actives_tranform_miss_columns_node1726368799923 = DynamicFrame.fromDF(
    actives_tranform_miss_columns_node1726368799923.select(
        list(actives_tranform_miss_columns_node1726368799923.keys())[0]).toDF(), glueContext,
    "actives_tranform_miss_columns_node1726368799923")
actives_tranform_miss_columns_node1726368799923 = ApplyMapping.apply(frame=actives_tranform_miss_columns_node1726368799923,
                                                 mappings=[("cpn", "string", "company", "string"),
                                                           ("employee_id", "long", "employee_id", "bigint"),
                                                           ("hire_date", "date", "hire_date", "date"),
                                                           (
                                                               "employment_status", "string", "employment_status",
                                                               "string"),
                                                           ("time_type", "string", "time_type", "string"),
                                                           ("job_profile", "string", "job_profile", "string"),
                                                           ("fof_entity", "string", "fof_entity", "string"),
                                                           ("fof_cost_center", "string", "fof_cost_center", "string"),
                                                           ("cost_center", "string", "cost_center", "string"),
                                                           ("location", "string", "location", "string"),
                                                           (
                                                               "termination_date", "null", "ti_termination_date",
                                                               "date"),
                                                           ("facility", "string", "facility", "string"),
                                                           ("supervisor", "string", "supervisor", "string"),
                                                           ("tenure", "null", "tenure", "float"),
                                                               (
                                                               "reason_for_leaving", "string",
                                                               "ti_reason_for_leaving",
                                                               "string"),
                                                           ("position", "string", "position", "string"),
                                                           ("gender", "string", "gender", "string"),
                                                           ("age", "int", "age", "int"),
                                                           ("race_ethnicity", "string", "race_ethnicity", "string"),
                                                           ("flsa_status", "string", "flsa_status", "string"),
                                                           ("year", "string", "year", "string"),
                                                           ("month", "string", "month", "string"),
                                                           ("day", "string", "day", "string"), ],
                                                 transformation_ctx="actives_tranform_miss_columns_node1726368799923")
logger.info("Estoy en el segundo union")
actives_tranform_miss_columns_node1726368799923.printSchema()
DropDuplicatesnh_node1726373714238.printSchema()
# Script generated for node union_new_hires_andactive
union_new_hires_andactive_node1726377088815 = sparkUnion(glueContext, unionType="ALL",
                                                         mapping={
                                                             "source1": actives_tranform_miss_columns_node1726368799923,
                                                             "source2": DropDuplicatesnh_node1726373714238},
                                                         transformation_ctx="union_new_hires_andactive_node1726377088815")

DropDuplicates_TerminInmissings_node1726373714238 = DynamicFrame.fromDF(
    TerminInmissings_node1726358212959.toDF().dropDuplicates(), glueContext,
    "DropDuplicates_TerminInmissings_node1726373714238")

# Script generated for node SQL Query
SqlQuery4 = '''
update new_active 
set new_active.termination_date = myDataSource.termination_date, 
new_active.reason_for_leaving = myDataSource.reason_for_leaving 
from new_active 
inner join myDataSource
 on new_active.hire_date = myDataSource.hire_date and new_active.employee_id = myDataSource.employee_id
'''
SQLQuery_node1726375952402 = sparkSqlQuery(glueContext, query=SqlQuery4,
                                           mapping={"myDataSource": DropDuplicates_TerminInmissings_node1726373714238,
                                                    "new_active": union_new_hires_andactive_node1726377088815},
                                           transformation_ctx="SQLQuery_node1726375952402")

# Script generated for node AWS Glue Data Catalog
AWSGlueDataCatalog_node1726377790217_df = SQLQuery_node1726375952402.toDF()
AWSGlueDataCatalog_node1726377790217 = glueContext.write_data_frame.from_catalog(
    frame=AWSGlueDataCatalog_node1726377790217_df, database="smp_workday_master", table_name="active_employee_history",
    additional_options={})

job.commit()
