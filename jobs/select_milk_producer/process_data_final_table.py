import sys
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


information = {"kpi_table":{
                "kpi_table_name":"cost_per_cwt_company",
                "schema":"smp_pro_kpis",
                "frequency": "monthly"
            },
            "missing_table":{
                "kpi_table_name":"cost_per_cwt_weekly",
                "schema":"smp_core_kpi_file_master",
                "frequency": "weekly"
            },
    "requested_data":{
        "companies":[],
        "from":"2024-01-01",
    },
    "bucket_data":{
        "path": "smp/data/KPIS_DATA/",
        "bucket_name": "ebi-pro-master-data"
    }
}

kpi_table = glueContext.create_dynamic_frame.from_catalog(database=information['kpi_table']['schema'], table_name=information['kpi_table']['kpi_table_name'], transformation_ctx="kpi_table")

kpi_missing_frequency = glueContext.create_dynamic_frame.from_catalog(database=information['missing_table']['schema'], table_name=information['missing_table']['kpi_table_name'], transformation_ctx="kpi_table_core")

columns = [field.name for field in kpi_table.schema().fields]
print(columns)

columns = [field.name for field in kpi_missing_frequency.schema().fields]
print(columns)



sql_kpi_updated=f'''

select date,
       value,
       company,
       '{information["kpi_table"]["frequency"]}' as frequency,
        year(date) AS year,
        month(date) AS month       
    from table_name_ 
'''


kpi_updated = spark_data_t.sparkSqlQuery(query=sql_kpi_updated,
                                      mapping={"table_name_": kpi_table},
                                      transformation_ctx="clean_procedures")
sql_missing_updated=f'''

select date,
       value,
       company,
       '{information["missing_table"]["frequency"]}' as frequency,
        year(date) AS year,
        month(date) AS month       
    from table_name_ 
'''

missing_updated = spark_data_t.sparkSqlQuery(query=sql_missing_updated,
                                      mapping={"table_name_": kpi_missing_frequency},
                                      transformation_ctx="clean_procedures")


total_table = spark_data_t.sparkUnion( unionType="ALL",
                                      mapping={"source1": missing_updated,
                                               "source2": kpi_updated},
                                      transformation_ctx="terminations_total_table")


sql_missing_updated= f'''

WITH
date_limits AS (
    SELECT
      min(date) AS min_date,
      last_day(current_date()) AS max_date
    FROM mi_tabla
),
all_dates AS (
    SELECT explode(sequence(min_date, max_date, interval 1 day)) AS date
    FROM date_limits
),
sundays AS (
    SELECT date, 'weekly' AS frequency
    FROM all_dates
    WHERE date_format(date, 'u') = 7
),
first_of_month AS (
    SELECT date, 'monthly' AS frequency
    FROM all_dates
    WHERE day(date) = 1
),
calendar AS (
    SELECT date, frequency FROM sundays
    UNION ALL
    SELECT date, frequency FROM first_of_month
),
calendar_ext AS (
    SELECT date, frequency, month(date) as month, year(date) as year
    FROM calendar
),
companies AS (
  SELECT 'CDF' AS company UNION ALL
  SELECT 'CDFSW' UNION ALL
  SELECT 'MHF - NL' UNION ALL
  SELECT 'MHF - TO' UNION ALL
    SELECT 'SCS'
),
all_combinations AS (
    SELECT c.date, c.frequency, c.month, c.year, co.company
    FROM calendar_ext c
    CROSS JOIN companies co
)
SELECT 
   a.date,
   a.frequency,
   a.month,
   a.year,
   a.company,
   b.value
FROM all_combinations a
LEFT JOIN mi_tabla b
 ON a.date = b.date
AND a.frequency = b.frequency
AND a.month = b.month
AND a.year = b.year
AND a.company = b.company
ORDER BY a.date, a.frequency, a.company




'''

final_total_table = spark_data_t.sparkSqlQuery(query=sql_missing_updated,
                                      mapping={"mi_tabla": total_table},
                                      transformation_ctx="clean_procedures")

sql_period_time_colum= f'''

WITH
first_sunday AS (
  SELECT
    date_sub(date_trunc('MONTH', current_date()), dayofweek(date_trunc('MONTH', current_date())) - 1 ) AS first_sunday
),
params AS (
  SELECT
    date_trunc('MONTH', current_date()) AS first_of_month,
    last_day(current_date()) AS last_of_month,
    date_trunc('MONTH', add_months(current_date(), -1)) AS first_of_lastmonth
)
SELECT
  t.*,
  CASE
    WHEN 
      t.frequency = 'weekly'
      AND t.date >= (SELECT first_sunday FROM first_sunday)
      AND t.date <= (SELECT last_of_month FROM params)
    THEN CONCAT('week',
      LEAST(1 + FLOOR(
        DATEDIFF(t.date, (SELECT first_sunday FROM first_sunday)) / 7
      ), 5)
    )
    WHEN
      t.frequency = 'monthly'
      AND t.date = (SELECT first_of_month FROM params)
    THEN 'currentmonth'
    WHEN
      t.frequency = 'monthly'
      AND t.date = (SELECT first_of_lastmonth FROM params)
    THEN 'lastmonth'
    ELSE NULL
  END AS time_period
FROM mi_tabla as t
ORDER BY t.date, t.frequency, t.company
;




'''

period_time_colum_table = spark_data_t.sparkSqlQuery(query=sql_period_time_colum,
                                      mapping={"mi_tabla": final_total_table},
                                      transformation_ctx="clean_procedures")


get_upload_data = GetAndUploadData(glue_job, {}, {})
get_upload_data.upload_data_one_file(period_time_colum_table, f"{information['bucket_data']['path']}{information['kpi_table']['kpi_table_name']}", information['bucket_data']['bucket_name'],
                                     f"{information['kpi_table']['kpi_table_name']}.parquet")