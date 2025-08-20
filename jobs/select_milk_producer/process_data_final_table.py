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

companies_array = ['CDF', 'CDFSW', 'MHF - NL', 'MHF - TO', 'SCS']
needed_tables = {"table_sources":
    [
        {
            "table_name": "kpi_counts_types",
            "database": "smp_pro_kpis"
        },
        {
            "table_name": "kpi_cpp_by_loc",
            "database": "smp_pro_kpis"
        },
        {
            "table_name": "labor_and_pounds_per_day",
            "database": "smp_pro_kpis"
        },
        {
            "table_name": "production_time_sum",
            "database": "smp_pro_kpis"
        },
        {
            "table_name": "warehouse_shipment_daily",
            "database": "smp_pro_kpis"
        },
        {
            "table_name": "complaints_daily",
            "database": "smp_pro_kpis"
        },
        {
            "table_name": "job_requisition_historical",
            "database": "smp_pro_kpis"
        },
        {
            "table_name": "sales_shipments_daily",
            "database": "smp_pro_kpis"
        },
        {
            "table_name": "pounds_in_1M_and_complaints",
            "database": "smp_pro_kpis"
        },
        {
            "table_name": "pounds_in_out_daily",
            "database": "smp_pro_kpis"
        },
        {
            "table_name": "osha_monthly_accumulated",
            "database": "smp_pro_kpis"
        },
        {
            "table_name": "osha_monthly_accumulated_company",
            "database": "smp_pro_kpis"
        },
        {
            "table_name": "production_schedule_daily",
            "database": "smp_pro_kpis"
        },
        {
            "table_name": "production_target_daily",
            "database": "smp_pro_kpis"
        },
        {
            "table_name": "courses_historical_compress",
            "database": "smp_pro_kpis"
        },
        {
            "table_name": "active_employee_compress",
            "database": "smp_workday_master"
        }
    ]}
arr_info = [{'kpi_table': {'kpi_table_name': 'asset_utilization_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'},
     'missing_table': {'kpi_table_name': 'asset_utilization_24_7_365__monthly', 'schema': 'smp_core_kpi_file_master',
                       'frequency': 'monthly'}, 'missing_table_dwh': {
        'query': "WITH kpi_asset_ut_by_faci AS \n(\n    SELECT\ncompany,\n        production_date ,\n        sum(run_time_minutes) as run_time_minutes ,\n        sum(labor_minutes) as labor_minutes ,\n        sum(run_time_hours) as run_time_hours ,\n        sum(labor_hours) as labor_hours ,\n        sum(calendar_time) as calendar_time\n    FROM \n        production_time_sum\n    WHERE routing_no not in ('CONTRACT BLENDING MH','NL-REBAG','NL-RELABEL','PILOTPROC','PLASMA','REBAG','RELABEL','TO-REBAG')\n    GROUP BY \n    \tcompany, production_date\n    ORDER BY \n    \tcompany, production_date\n), kpi_weekly as\n(\nSELECT \n    date_format(date_add(date_trunc('week', date_add(production_date, 1)), -1), 'yyyy-MM-dd') as date, \n    (sum(run_time_hours)/sum(calendar_time)) as value,\n    company,\n    'weekly' AS frequency,\n    EXTRACT(month FROM date_add(date_trunc('week', date_add(production_date, 1)), -1)) AS month,\n    EXTRACT(year FROM date_add(date_trunc('week', date_add(production_date, 1)), -1)) AS year\nFROM \n    kpi_asset_ut_by_faci\nGROUP BY\n    date_add(date_trunc('week', date_add(production_date, 1)), -1),\n    company,\n    EXTRACT(month FROM date_add(date_trunc('week', date_add(production_date, 1)), -1)),\n    EXTRACT(year FROM date_add(date_trunc('week', date_add(production_date, 1)), -1))\n), kpi_monthly as\n(\nSELECT \n    date_format(date_trunc('month', production_date), 'yyyy-MM-dd') as date, \n    (sum(run_time_hours)/sum(calendar_time)) as value,\n    company,\n    'monthly' AS frequency,\n    EXTRACT(month FROM production_date) AS month,\n    EXTRACT(year FROM production_date) AS year\nFROM \n    kpi_asset_ut_by_faci\nGROUP BY\n    date_trunc('month', production_date),\n    company,\n    EXTRACT(month FROM production_date),\n    EXTRACT(year FROM production_date)\n)\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_weekly\nUNION ALL\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_monthly\nORDER BY\n    company, year, month, frequency, date; ",
        'data_source': ['production_time_sum'], 'frequency': 'monthly'}}]

print("Antes del table mapping")
table_mapping = {}
for table in needed_tables['table_sources']:
    AthenaTable = glue_job.glue_context.create_dynamic_frame.from_catalog(database=table["database"],
                                                                          table_name=table["table_name"],
                                                                          transformation_ctx=table[
                                                                              "table_name"])
    table_mapping[table['table_name']] = AthenaTable
print("Antes del for")
for information in arr_info:
    print(f"Antes de kpi table = {information['kpi_table']['kpi_table_name']}")
    kpi_table = glueContext.create_dynamic_frame.from_catalog(database=information['kpi_table']['schema'],
                                                              table_name=information['kpi_table']['kpi_table_name'],
                                                              transformation_ctx="kpi_table")
    tables_union = []

    sql_kpi_updated = f'''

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
    tables_union.append(kpi_updated)

    if information.get('missing_table'):
        print(f"Antes de missing_table table = {information['missing_table']['kpi_table_name']}")
        kpi_missing_frequency = glueContext.create_dynamic_frame.from_catalog(
            database=information['missing_table']['schema'], table_name=information['missing_table']['kpi_table_name'],
            transformation_ctx="kpi_table_core")

        sql_missing_updated = f'''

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

        tables_union.append(missing_updated)

    if information.get('missing_table_dwh'):
        print(f"Antes de missing_table_dwh table = {information['missing_table_dwh']['query']}")

        aux_mapping_2 = {key: table_mapping[key] for key in information['missing_table_dwh']['data_source']}
        missing_table_dwh = spark_data_t.sparkSqlQuery(query=information['missing_table_dwh']['query'],
                                                       mapping=aux_mapping_2,
                                                       transformation_ctx="kpi_table")
        del aux_mapping_2
        print(f"Antes de missing_table_dwh_sql = {information['missing_table_dwh']['query']}")
        missing_table_dwh_sql = f'''
                        
                        select date,
                               value,
                               company,
                               '{information["missing_table_dwh"]["frequency"]}' as frequency,
                                year(date) AS year,
                                month(date) AS month   
                            from table_name_ 
                            where frequency = '{information['missing_table_dwh']['frequency']}'
                        '''

        missing_table_dwh_updated = spark_data_t.sparkSqlQuery(query=missing_table_dwh_sql,
                                                               mapping={"table_name_": missing_table_dwh},
                                                               transformation_ctx="kpi_table")
        tables_union.append(missing_table_dwh_updated)
    total_table = kpi_updated
    if len(tables_union) >= 2:
        total_table = spark_data_t.sparkUnion(unionType="ALL",
                                              mapping={"source1": tables_union[0],
                                              "source2": tables_union[1]},
                                              transformation_ctx="terminations_total_table")
        if len(tables_union) > 2:
            total_table = spark_data_t.sparkUnion(unionType="ALL",
                                                  mapping={"source1": total_table,
                                                           "source2": tables_union[2]},
                                                  transformation_ctx="terminations_total_table")


    print(f"Antes de COUNT = ")
    n_result_sql = """
                   SELECT COUNT(*) AS n
                   FROM table_name_
                   WHERE company = 'MHF' \
                   """

    n_result_table = spark_data_t.sparkSqlQuery(query=n_result_sql,
                                                mapping={"table_name_": total_table},
                                                transformation_ctx="clean_procedures")

    n_result = n_result_table.toDF().collect()[0]['n']
    print(f"Antes de n_result = {n_result}")
    if n_result > 0:
        companies_for_sql = [company for company in companies_array if company not in ('MHF - NL', 'MHF - TO')]
        companies_for_sql.append('MHF')
    else:
        companies_for_sql = companies_array

    companies_sql = " UNION ALL\n".join([f"SELECT '{company}' AS company" if i == 0 else f"SELECT '{company}'"
                                         for i, company in enumerate(companies_for_sql)])

    print(f"Antes de MISSING UPDATED = {companies_sql}")

    sql_missing_updated = f'''
    
    WITH
    date_limits AS (
        SELECT
          min(date) AS min_date,
          last_day(current_date()) AS max_date
        FROM mi_tabla
    ),
    all_dates AS (
        SELECT explode(sequence(cast(min_date as date), cast(max_date as date), interval 1 day)) AS date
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
      {companies_sql}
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

    sql_period_time_colum = f'''
    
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
            AND 1 + FLOOR(DATEDIFF(t.date, (SELECT first_sunday FROM first_sunday)) / 7) <= 5
          THEN CONCAT('week', 1 + FLOOR(DATEDIFF(t.date, (SELECT first_sunday FROM first_sunday)) / 7))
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
    get_upload_data.upload_data_one_file(period_time_colum_table,
                                         f"{information['bucket_data']['path']}{information['kpi_table']['kpi_table_name']}",
                                         information['bucket_data']['bucket_name'],
                                         f"{information['kpi_table']['kpi_table_name']}.parquet")
