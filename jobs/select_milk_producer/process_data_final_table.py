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
            "table_name": "goals",
            "database": "smp_ext_goals_files_master"
        },
        {
            "table_name": "kpi_goals_tables_calc",
            "database": "smp_ext_goals_files_master"
        },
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
arr_info =[{'kpi_table': {'kpi_table_name': 'asset_utilization_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table': {'kpi_table_name': 'asset_utilization_24_7_365__monthly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'monthly'}}, {'missing_table_dwh': {'query': " WITH kpi_asset_ut_by_faci AS \n(\n    SELECT\ncompany,\n        production_date ,\n        sum(run_time_minutes) as run_time_minutes ,\n        sum(labor_minutes) as labor_minutes ,\n        sum(run_time_hours) as run_time_hours ,\n        sum(labor_hours) as labor_hours ,\n        sum(calendar_time) as calendar_time\n    FROM \n        production_time_sum\n    WHERE routing_no not in ('CONTRACT BLENDING MH','NL-REBAG','NL-RELABEL','PILOTPROC','PLASMA','REBAG','RELABEL','TO-REBAG')\n    GROUP BY \n            company, production_date\n    ORDER BY \n            company, production_date\n), kpi_weekly as\n(\nSELECT \n    date_format(date_add(date_trunc('week', date_add(production_date, 1)), -1), 'yyyy-MM-dd') as date, \n    (sum(run_time_hours)/sum(calendar_time)) as value,\n    company,\n    'weekly' AS frequency,\n    EXTRACT(month FROM date_add(date_trunc('week', date_add(production_date, 1)), -1)) AS month,\n    EXTRACT(year FROM date_add(date_trunc('week', date_add(production_date, 1)), -1)) AS year\nFROM \n    kpi_asset_ut_by_faci\nGROUP BY\n    date_add(date_trunc('week', date_add(production_date, 1)), -1),\n    company,\n    EXTRACT(month FROM date_add(date_trunc('week', date_add(production_date, 1)), -1)),\n    EXTRACT(year FROM date_add(date_trunc('week', date_add(production_date, 1)), -1))\n), kpi_monthly as\n(\nSELECT \n    date_format(date_trunc('month', production_date),'yyyy-MM-dd') as date, \n    (sum(run_time_hours)/sum(calendar_time)) as value,\n    company,\n    'monthly' AS frequency,\n    EXTRACT(month FROM production_date) AS month,\n    EXTRACT(year FROM production_date) AS year\nFROM \n    kpi_asset_ut_by_faci\nGROUP BY\n    date_trunc('month', production_date),\n    company,\n    EXTRACT(month FROM production_date),\n    EXTRACT(year FROM production_date)\n)\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_weekly\nUNION ALL\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_monthly\nORDER BY\n    company, year, month, frequency, date; ", 'data_source': ['production_time_sum'], 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'performance_precursor_to_oee_lbs_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'performance_precursor_to_oee__weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}, {'missing_table_dwh': {'query': "WITH kpi_monthly as\n(\nSELECT \n    date_format(date_trunc('month',production_date),'yyyy-MM-dd') as date,\n    company,\n    CASE\n        WHEN sum(max_output) != 0  THEN (sum(net_production)/sum(max_output))\n        ELSE 0\n    END as value,\n    'monthly' AS frequency,\n    EXTRACT(month FROM production_date) AS month,\n    EXTRACT(year FROM production_date) AS year\nFROM\n    production_target_daily where routing_no in ('PLOW','PRESTON','PLOUGH','AGG','NL-LARGE PACK','NL-SMALL PACK BLEND','AIR','RIB','TO-LARGE PACK')\nGROUP BY \n    date_trunc('month',production_date),\n    company,\n    EXTRACT(month FROM production_date),\n    EXTRACT(year FROM production_date)\n), kpi_weekly as\n(\nSELECT \n    date_format(date_add(date_trunc('week', date_add(production_date, 1)), -1), 'yyyy-MM-dd') as date,\n    company,\n    CASE\n        WHEN sum(max_output) != 0  THEN (sum(net_production)/sum(max_output))\n        ELSE 0\n    END as value,\n    'weekly' AS frequency,\n    EXTRACT(month FROM date_add(date_trunc('week', date_add(production_date, 1)), -1)) AS month,\n    EXTRACT(year FROM date_add(date_trunc('week', date_add(production_date, 1)), -1)) AS year\nFROM\n    production_target_daily where routing_no in ('PLOW','PRESTON','PLOUGH','AGG','NL-LARGE PACK','NL-SMALL PACK BLEND','AIR','RIB','TO-LARGE PACK')\nGROUP BY \n    date_add(date_trunc('week', date_add(production_date, 1)), -1),\n    company,\n    EXTRACT(month FROM date_add(date_trunc('week', date_add(production_date, 1)), -1)),\n    EXTRACT(year FROM date_add(date_trunc('week', date_add(production_date, 1)), -1))\n)\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_weekly\nUNION ALL\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_monthly\nORDER BY\n    company, year, month, frequency, date;", 'data_source': ['production_target_daily'], 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'performance_precursor_to_oee_units_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table_dwh': {'query': "WITH kpi_monthly as\n(\nSELECT \n    date_format(date_trunc('month',production_date),'yyyy-MM-dd') as date,\n    company,\n    CASE\n        WHEN sum(max_output) != 0  THEN (sum(net_production)/sum(max_output))\n        ELSE 0\n    END as value,\n    'monthly' AS frequency,\n    EXTRACT(month FROM production_date) AS month,\n    EXTRACT(year FROM production_date) AS year\nFROM\n    production_target_daily where routing_no in ('ROTARY 1','NL-SMALL PACK FILL','CAN 3','CAN 2','CAN 1')\nGROUP BY \n    date_trunc('month',production_date),\n    company,\n    EXTRACT(month FROM production_date),\n    EXTRACT(year FROM production_date)\n), kpi_weekly as\n(\nSELECT \n    date_format(date_add(date_trunc('week', date_add(production_date, 1)), -1), 'yyyy-MM-dd') as date,\n    company,\n    CASE\n        WHEN sum(max_output) != 0  THEN (sum(net_production)/sum(max_output))\n        ELSE 0\n    END as value,\n    'weekly' AS frequency,\n    EXTRACT(month FROM date_add(date_trunc('week', date_add(production_date, 1)), -1)) AS month,\n    EXTRACT(year FROM date_add(date_trunc('week', date_add(production_date, 1)), -1)) AS year\nFROM\n    production_target_daily where routing_no in ('ROTARY 1','NL-SMALL PACK FILL','CAN 3','CAN 2','CAN 1')\nGROUP BY \n    date_add(date_trunc('week', date_add(production_date, 1)), -1),\n    company,\n    EXTRACT(month FROM date_add(date_trunc('week', date_add(production_date, 1)), -1)),\n    EXTRACT(year FROM date_add(date_trunc('week', date_add(production_date, 1)), -1))\n)\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_weekly\nUNION ALL\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_monthly\nORDER BY\n    company, year, month, frequency, date;", 'data_source': ['labor_and_pounds_per_day'], 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'pounds_per_labor_hour_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table': {'kpi_table_name': 'pounds_per_labor_hour_retail__monthly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'monthly'}}, {'missing_table_dwh': {'query': "WITH kpi_monthly as\n(\n    SELECT \n        date_format(date_trunc('month',production_date),'yyyy-MM-dd') AS date,\n        SUM(pounds)/SUM(labor_hours) AS value,\n        company,\n        'monthly' AS frequency,\n        EXTRACT(month FROM production_date) AS month,\n        EXTRACT(year FROM production_date) AS year\n    FROM \n        labor_and_pounds_per_day\n    WHERE \n        routing_no not in ('CONTRACT BLENDING MH','NL-REBAG','NL-RELABEL','PILOTPROC','PLASMA','REBAG','RELABEL','TO-REBAG')\n    GROUP BY \n        date_trunc('month',production_date), \n        company,\n        EXTRACT(month FROM production_date),\n        EXTRACT(year FROM production_date)\n), kpi_weekly as\n(\n    SELECT \n        date_format(date_add(date_trunc('week', date_add(production_date, 1)), -1), 'yyyy-MM-dd') as date,\n        SUM(pounds)/SUM(labor_hours) AS value,\n        company,\n        'weekly' AS frequency,\n        EXTRACT(month FROM date_add(date_trunc('week', date_add(production_date, 1)), -1)) AS month,\n        EXTRACT(year FROM date_add(date_trunc('week', date_add(production_date, 1)), -1)) AS year\n    FROM \n        labor_and_pounds_per_day\n    WHERE \n        routing_no not in ('CONTRACT BLENDING MH','NL-REBAG','NL-RELABEL','PILOTPROC','PLASMA','REBAG','RELABEL','TO-REBAG')\n    GROUP BY \n        date_add(date_trunc('week', date_add(production_date, 1)), -1), \n        company,\n        EXTRACT(month FROM date_add(date_trunc('week', date_add(production_date, 1)), -1)),\n        EXTRACT(year FROM date_add(date_trunc('week', date_add(production_date, 1)), -1))\n)\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_weekly\nUNION ALL\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_monthly\nORDER BY\n    company, year, month, frequency, date;\n", 'data_source': ['labor_and_pounds_per_day'], 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'n_of_loads_total_butter_produced_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table': {'kpi_table_name': 'of_loads_total_butter_produced_monthly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'n_of_loads_total_cream_load_outs_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table': {'kpi_table_name': 'of_loads_total_cream_load_outs_monthly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'n_of_loads_total_milk_received_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table': {'kpi_table_name': 'of_loads_total_milk_received_monthly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'branding_blending_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table_dwh': {'query': " WITH kpi_counts_types_week AS \n(\n   SELECT\n    date_add(date_trunc('week', date_add(production_date, 1)), -1) semana_inicio\n   , routing_no\n   , SUM(total_eaches_produced) total_eaches_produced\n   , SUM(scheduled_eaches_per_day) total_scheduled_eaches\n   , (SUM(total_eaches_produced) / SUM(scheduled_eaches_per_day)) kpi_value\n   , company\n   FROM\n     kpi_counts_types\n   GROUP BY  date_add(date_trunc('week', date_add(production_date, 1)), -1), routing_no, company\n), kpi_counts_types_month as\n(\n   SELECT\n     date_trunc('month', production_date) mes_inicio\n   , routing_no\n   , SUM(total_eaches_produced) total_eaches_produced\n   , SUM(scheduled_eaches_per_day) total_scheduled_eaches\n   , (SUM(total_eaches_produced) / SUM(scheduled_eaches_per_day)) kpi_value\n   , company\n   FROM\n     kpi_counts_types\n   GROUP BY date_trunc('month', production_date), routing_no, company\n), kpi_weekly as\n(\nSELECT\n    date_format(semana_inicio, 'yyyy-MM-dd') as date,\n    company,\n    SUM(total_eaches_produced)/SUM(total_scheduled_eaches)*100 as value,\n    'weekly' AS frequency,\n    EXTRACT(month FROM semana_inicio) AS month,\n    EXTRACT(year FROM semana_inicio) AS year\nFROM \n    kpi_counts_types_week \nWHERE \n    routing_no in ('PLOUGH','AIR','PRESTON') \nGROUP BY \n    semana_inicio, \n    company,\n    EXTRACT(month FROM semana_inicio),\n    EXTRACT(year FROM semana_inicio)\n), kpi_monthly as\n(\nSELECT\n    date_format(mes_inicio,'yyyy-MM-dd') as date,\n    company,\n    SUM(total_eaches_produced)/SUM(total_scheduled_eaches)*100 as value,\n    'month' AS frequency,\n    EXTRACT(month FROM mes_inicio) AS month,\n    EXTRACT(year FROM mes_inicio) AS year\nFROM \n    kpi_counts_types_month \nWHERE \n    routing_no in ('PLOUGH','AIR','PRESTON') \nGROUP BY \n    mes_inicio, \n    company,\n    EXTRACT(month FROM mes_inicio),\n    EXTRACT(year FROM mes_inicio)\n)\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_weekly\nUNION ALL\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_monthly\nORDER BY\n    company, year, month, frequency, date;\n", 'data_source': ['kpi_counts_types'], 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'canning_units_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table_dwh': {'query': " WITH kpi_counts_types_week AS \n(\n   SELECT\n     date_add(date_trunc('week', date_add(production_date, 1)), -1) semana_inicio\n   , routing_no\n   , SUM(total_eaches_produced) total_eaches_produced\n   , SUM(scheduled_eaches_per_day) total_scheduled_eaches\n   , (SUM(total_eaches_produced) / SUM(scheduled_eaches_per_day)) kpi_value\n   , company\n   FROM\n     kpi_counts_types\n   GROUP BY date_add(date_trunc('week', date_add(production_date, 1)), -1), routing_no, company\n), kpi_counts_types_month as\n(\n   SELECT\n     date_trunc('month', production_date) mes_inicio\n   , routing_no\n   , SUM(total_eaches_produced) total_eaches_produced\n   , SUM(scheduled_eaches_per_day) total_scheduled_eaches\n   , (SUM(total_eaches_produced) / SUM(scheduled_eaches_per_day)) kpi_value\n   , company\n   FROM\n     kpi_counts_types\n   GROUP BY date_trunc('month', production_date), routing_no, company\n), kpi_weekly as\n(\nSELECT\n    date_format(semana_inicio, 'yyyy-MM-dd') as date,\n    company,\n    SUM(total_eaches_produced)/SUM(total_scheduled_eaches)*100 as value,\n    'weekly' AS frequency,\n    EXTRACT(month FROM semana_inicio) AS month,\n    EXTRACT(year FROM semana_inicio) AS year\nFROM \n    kpi_counts_types_week \nWHERE \n    routing_no in ('CAN 1','CAN 2','CAN 3', 'ROTARY 1') \nGROUP BY \n    semana_inicio, \n    company,\n    EXTRACT(month FROM semana_inicio),\n    EXTRACT(year FROM semana_inicio)\n), kpi_monthly as\n(\nSELECT\n    date_format(mes_inicio,'yyyy-MM-dd') as date,\n    company,\n    SUM(total_eaches_produced)/SUM(total_scheduled_eaches)*100 as value,\n    'month' AS frequency,\n    EXTRACT(month FROM mes_inicio) AS month,\n    EXTRACT(year FROM mes_inicio) AS year\nFROM \n    kpi_counts_types_month \nWHERE \n    routing_no in ('CAN 1','CAN 2','CAN 3', 'ROTARY 1')\nGROUP BY \n    mes_inicio, \n    company,\n    EXTRACT(month FROM mes_inicio),\n    EXTRACT(year FROM mes_inicio)\n)\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_weekly\nUNION ALL\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_monthly\nORDER BY\n    company, year, month, frequency, date;\n", 'data_source': ['kpi_counts_types'], 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'large_pack_lbs_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table_dwh': {'query': " WITH kpi_counts_types_week AS \n(\n   SELECT\n     date_add(date_trunc('week', date_add(production_date, 1)), -1) semana_inicio\n   , routing_no\n   , SUM(total_eaches_produced) total_eaches_produced\n   , SUM(scheduled_eaches_per_day) total_scheduled_eaches\n   , (SUM(total_eaches_produced) / SUM(scheduled_eaches_per_day)) kpi_value\n   , company\n   FROM\n     kpi_counts_types\n   GROUP BY date_add(date_trunc('week', date_add(production_date, 1)), -1), routing_no, company\n), kpi_counts_types_month as\n(\n   SELECT\n     date_trunc('month', production_date) mes_inicio\n   , routing_no\n   , SUM(total_eaches_produced) total_eaches_produced\n   , SUM(scheduled_eaches_per_day) total_scheduled_eaches\n   , (SUM(total_eaches_produced) / SUM(scheduled_eaches_per_day)) kpi_value\n   , company\n   FROM\n     kpi_counts_types\n   GROUP BY date_trunc('month', production_date), routing_no, company\n), kpi_weekly as\n(\nSELECT\n    date_format(semana_inicio, 'yyyy-MM-dd') as date,\n    company,\n    SUM(total_eaches_produced)/SUM(total_scheduled_eaches)*100 as value,\n    'weekly' AS frequency,\n    EXTRACT(month FROM semana_inicio) AS month,\n    EXTRACT(year FROM semana_inicio) AS year\nFROM \n    kpi_counts_types_week \nWHERE \n    routing_no in ('TO-LARGE PACK','NL-LARGE PACK')\nGROUP BY \n    semana_inicio, \n    company,\n    EXTRACT(month FROM semana_inicio),\n    EXTRACT(year FROM semana_inicio)\n), kpi_monthly as\n(\nSELECT\n    date_format(mes_inicio,'yyyy-MM-dd') as date,\n    company,\n    SUM(total_eaches_produced)/SUM(total_scheduled_eaches)*100 as value,\n    'month' AS frequency,\n    EXTRACT(month FROM mes_inicio) AS month,\n    EXTRACT(year FROM mes_inicio) AS year\nFROM \n    kpi_counts_types_month \nWHERE \n    routing_no in ('TO-LARGE PACK','NL-LARGE PACK')\nGROUP BY \n    mes_inicio, \n    company,\n    EXTRACT(month FROM mes_inicio),\n    EXTRACT(year FROM mes_inicio)\n)\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_weekly\nUNION ALL\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_monthly\nORDER BY\n    company, year, month, frequency, date;\n", 'data_source': ['kpi_counts_types'], 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'lbs_milk_processed_labor_hour_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table': {'kpi_table_name': 'lbs_milk_processed_labor_hour_monthly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'less_than_truckload_shipments_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'small_pack_units_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table_dwh': {'query': " WITH kpi_counts_types_week AS \n(\n   SELECT\n     date_add(date_trunc('week', date_add(production_date, 1)), -1) semana_inicio\n   , routing_no\n   , SUM(total_eaches_produced) total_eaches_produced\n   , SUM(scheduled_eaches_per_day) total_scheduled_eaches\n   , (SUM(total_eaches_produced) / SUM(scheduled_eaches_per_day)) kpi_value\n   , company\n   FROM\n     kpi_counts_types\n   GROUP BY date_add(date_trunc('week', date_add(production_date, 1)), -1), routing_no, company\n), kpi_counts_types_month as\n(\n   SELECT\n     date_trunc('month', production_date) mes_inicio\n   , routing_no\n   , SUM(total_eaches_produced) total_eaches_produced\n   , SUM(scheduled_eaches_per_day) total_scheduled_eaches\n   , (SUM(total_eaches_produced) / SUM(scheduled_eaches_per_day)) kpi_value\n   , company\n   FROM\n     kpi_counts_types\n   GROUP BY date_trunc('month', production_date), routing_no, company\n), kpi_weekly as\n(\nSELECT\n    date_format(semana_inicio, 'yyyy-MM-dd') as date,\n    company,\n    SUM(total_eaches_produced)/SUM(total_scheduled_eaches)*100 as value,\n    'weekly' AS frequency,\n    EXTRACT(month FROM semana_inicio) AS month,\n    EXTRACT(year FROM semana_inicio) AS year\nFROM \n    kpi_counts_types_week \nWHERE \n    routing_no in ('NL-SMALL PACK FILL')\nGROUP BY \n    semana_inicio, \n    company,\n    EXTRACT(month FROM semana_inicio),\n    EXTRACT(year FROM semana_inicio)\n), kpi_monthly as\n(\nSELECT\n    date_format(mes_inicio,'yyyy-MM-dd') as date,\n    company,\n    SUM(total_eaches_produced)/SUM(total_scheduled_eaches)*100 as value,\n    'month' AS frequency,\n    EXTRACT(month FROM mes_inicio) AS month,\n    EXTRACT(year FROM mes_inicio) AS year\nFROM \n    kpi_counts_types_month \nWHERE \n    routing_no in ('NL-SMALL PACK FILL')\nGROUP BY \n    mes_inicio, \n    company,\n    EXTRACT(month FROM mes_inicio),\n    EXTRACT(year FROM mes_inicio)\n)\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_weekly\nUNION ALL\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_monthly\nORDER BY\n    company, year, month, frequency, date;\n", 'data_source': ['kpi_counts_types'], 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'small_pack_lbs_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table_dwh': {'query': "WITH kpi_counts_types_week AS \n(\n   SELECT\n     date_add(date_trunc('week', date_add(production_date, 1)), -1) semana_inicio\n   , routing_no\n   , SUM(total_eaches_produced) total_eaches_produced\n   , SUM(scheduled_eaches_per_day) total_scheduled_eaches\n   , (SUM(total_eaches_produced) / SUM(scheduled_eaches_per_day)) kpi_value\n   , company\n   FROM\n     kpi_counts_types\n   GROUP BY date_add(date_trunc('week', date_add(production_date, 1)), -1), routing_no, company\n), kpi_counts_types_month as\n(\n   SELECT\n     date_trunc('month', production_date) mes_inicio\n   , routing_no\n   , SUM(total_eaches_produced) total_eaches_produced\n   , SUM(scheduled_eaches_per_day) total_scheduled_eaches\n   , (SUM(total_eaches_produced) / SUM(scheduled_eaches_per_day)) kpi_value\n   , company\n   FROM\n     kpi_counts_types\n   GROUP BY date_trunc('month', production_date), routing_no, company\n), kpi_weekly as\n(\nSELECT\n    date_format(semana_inicio, 'yyyy-MM-dd') as date,\n    company,\n    SUM(total_eaches_produced)/SUM(total_scheduled_eaches)*100 as value,\n    'weekly' AS frequency,\n    EXTRACT(month FROM semana_inicio) AS month,\n    EXTRACT(year FROM semana_inicio) AS year\nFROM \n    kpi_counts_types_week \nWHERE \n    routing_no in ('NL-SMALL PACK BLEND')\nGROUP BY \n    semana_inicio, \n    company,\n    EXTRACT(month FROM semana_inicio),\n    EXTRACT(year FROM semana_inicio)\n), kpi_monthly as\n(\nSELECT\n    date_format(mes_inicio,'yyyy-MM-dd') as date,\n    company,\n    SUM(total_eaches_produced)/SUM(total_scheduled_eaches)*100 as value,\n    'month' AS frequency,\n    EXTRACT(month FROM mes_inicio) AS month,\n    EXTRACT(year FROM mes_inicio) AS year\nFROM \n    kpi_counts_types_month \nWHERE \n    routing_no in ('NL-SMALL PACK BLEND')\nGROUP BY \n    mes_inicio, \n    company,\n    EXTRACT(month FROM mes_inicio),\n    EXTRACT(year FROM mes_inicio)\n)\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_weekly\nUNION ALL\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_monthly\nORDER BY\n    company, year, month, frequency, date;\n", 'data_source': ['kpi_counts_types'], 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'small_pack_pouching_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table_dwh': {'query': " WITH kpi_counts_types_week AS \n(\n   SELECT\n     date_add(date_trunc('week', date_add(production_date, 1)), -1) semana_inicio\n   , routing_no\n   , SUM(total_eaches_produced) total_eaches_produced\n   , SUM(scheduled_eaches_per_day) total_scheduled_eaches\n   , (SUM(total_eaches_produced) / SUM(scheduled_eaches_per_day)) kpi_value\n   , company\n   FROM\n     kpi_counts_types\n   GROUP BY date_add(date_trunc('week', date_add(production_date, 1)), -1), routing_no, company\n), kpi_counts_types_month as\n(\n   SELECT\n     date_trunc('month', production_date) mes_inicio\n   , routing_no\n   , SUM(total_eaches_produced) total_eaches_produced\n   , SUM(scheduled_eaches_per_day) total_scheduled_eaches\n   , (SUM(total_eaches_produced) / SUM(scheduled_eaches_per_day)) kpi_value\n   , company\n   FROM\n     kpi_counts_types\n   GROUP BY date_trunc('month', production_date), routing_no, company\n), kpi_weekly as\n(\nSELECT\n    date_format(semana_inicio, 'yyyy-MM-dd') as date,\n    company,\n    SUM(total_eaches_produced)/SUM(total_scheduled_eaches)*100 as value,\n    'weekly' AS frequency,\n    EXTRACT(month FROM semana_inicio) AS month,\n    EXTRACT(year FROM semana_inicio) AS year\nFROM \n    kpi_counts_types_week \nWHERE \n    routing_no in ('POUCH 2','POUCH')\nGROUP BY \n    semana_inicio, \n    company,\n    EXTRACT(month FROM semana_inicio),\n    EXTRACT(year FROM semana_inicio)\n), kpi_monthly as\n(\nSELECT\n    date_format(mes_inicio,'yyyy-MM-dd') as date,\n    company,\n    SUM(total_eaches_produced)/SUM(total_scheduled_eaches)*100 as value,\n    'month' AS frequency,\n    EXTRACT(month FROM mes_inicio) AS month,\n    EXTRACT(year FROM mes_inicio) AS year\nFROM \n    kpi_counts_types_month \nWHERE \n    routing_no in ('POUCH 2','POUCH')\nGROUP BY \n    mes_inicio, \n    company,\n    EXTRACT(month FROM mes_inicio),\n    EXTRACT(year FROM mes_inicio)\n)\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_weekly\nUNION ALL\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_monthly\nORDER BY\n    company, year, month, frequency, date;\n", 'data_source': ['kpi_counts_types'], 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'employee_retention_rate_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table_dwh': {'query': "WITH week_set as (\n    SELECT DATE_ADD(DATE_TRUNC('week', MIN(hire_date)), -1) AS first_of_week\n    FROM active_employee_compress\n), month_set as (\n    SELECT DATE_TRUNC('month', MIN(hire_date)) AS first_of_month\n    FROM active_employee_compress\n), week_series as\n(\n    SELECT\n    week_start,\n    DATE_ADD(week_start, 7) AS week_end\n    FROM (\n        SELECT EXPLODE(SEQUENCE(first_of_week, CURRENT_DATE(), INTERVAL 7 DAY)) AS week_start\n        FROM week_set\n    )\n), month_series AS\n(\n    SELECT\n        month_start,\n        add_months(month_start, 1) AS month_end\n    FROM (\n        SELECT explode(sequence(first_of_month, current_date(), interval 1 month)) AS month_start\n        FROM month_set\n    )\n),total_counts_week AS \n(\n    SELECT \n        ms.week_start,\n        e.company,\n        COUNT(\n            CASE WHEN e.hire_date < ms.week_end \n            AND (e.termination_date IS NULL OR e.termination_date >= ms.week_end) \n            THEN 1 END\n        ) AS total_employee_end_month,\n        COUNT(\n            CASE WHEN e.hire_date <= ms.week_start \n            AND (e.termination_date IS NULL OR e.termination_date > ms.week_start) \n            THEN 1 END\n        ) AS total_employee_init_date,\n        COUNT(\n            CASE WHEN e.hire_date < ms.week_end \n            AND e.hire_date >= ms.week_start \n            THEN 1 END\n        ) AS new_hires \n    FROM \n        week_series ms \n    LEFT JOIN \n        active_employee_compress e ON e.hire_date < ms.week_end \n    WHERE \n        e.company NOT IN ('Farmers Select LLC (FS)','Select Services (SS)') \n    GROUP BY \n        ms.week_start, e.company\n), total_counts_month AS \n(\n    SELECT \n        ms.month_start,\n        e.company,\n        COUNT(\n            CASE WHEN e.hire_date < ms.month_end \n            AND (e.termination_date IS NULL OR e.termination_date >= ms.month_end) \n            THEN 1 END\n        ) AS total_employee_end_month,\n        COUNT(\n            CASE WHEN e.hire_date <= ms.month_start \n            AND (e.termination_date IS NULL OR e.termination_date > ms.month_start) \n            THEN 1 END\n        ) AS total_employee_init_date,\n        COUNT(\n            CASE WHEN e.hire_date < ms.month_end \n            AND e.hire_date >= ms.month_start \n            THEN 1 END\n        ) AS new_hires \n    FROM \n        month_series ms \n    LEFT JOIN \n        active_employee_compress e ON e.hire_date < ms.month_end \n    WHERE \n        e.company NOT IN ('Farmers Select LLC (FS)','Select Services (SS)') \n    GROUP BY \n        ms.month_start, e.company\n), kpi_weekly as\n(\n    SELECT \n        week_start as date,\n        company,\n        CASE WHEN total_employee_init_date > 0 \n        THEN ( (CAST(total_employee_end_month AS double) - CAST(new_hires AS double)) / CAST(total_employee_init_date AS double) ) * 100 \n        ELSE 0 END AS value,\n        'weekly' AS frequency,\n        EXTRACT(month FROM week_start) as month,\n        EXTRACT(year FROM week_start) as year\n    FROM \n        total_counts_week\n    ORDER BY \n        week_start  \n), kpi_monthly as\n(\n    SELECT \n        month_start as date,\n        company,\n        CASE WHEN total_employee_init_date > 0 \n        THEN ( (CAST(total_employee_end_month AS double) - CAST(new_hires AS double)) / CAST(total_employee_init_date AS double) ) * 100 \n        ELSE 0 END AS value,\n        'monthly' AS frequency,\n        EXTRACT(month FROM month_start) as month,\n        EXTRACT(year FROM month_start) as year\n    FROM \n        total_counts_month\n    ORDER BY \n        month_start  \n)\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_weekly\nUNION ALL\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_monthly\nORDER BY\n    year desc, month, frequency, date, company;", 'data_source': ['active_employee_compress'], 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'employee_turnover_rate_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table_dwh': {'query': "WITH week_set as (\n    SELECT DATE_ADD(DATE_TRUNC('week', MIN(hire_date)), -1) AS first_of_week\n    FROM active_employee_compress\n), month_set as (\n    SELECT DATE_TRUNC('month', MIN(hire_date)) AS first_of_month\n    FROM active_employee_compress\n), week_series as\n(\n    SELECT\n    week_start,\n    DATE_ADD(week_start, 7) AS week_end\n    FROM (\n        SELECT EXPLODE(SEQUENCE(first_of_week, CURRENT_DATE(), INTERVAL 7 DAY)) AS week_start\n        FROM week_set\n    )\n), month_series AS\n(\n    SELECT\n        month_start,\n        add_months(month_start, 1) AS month_end\n    FROM (\n        SELECT explode(sequence(first_of_month, current_date(), interval 1 month)) AS month_start\n        FROM month_set\n    )\n), total_counts_week AS \n(\n    SELECT \n        ms.week_start, \n        e.company, \n        COUNT(\n            CASE WHEN e.termination_date >= ms.week_start \n            AND e.termination_date < ms.week_end \n            AND e.hire_date < ms.week_end \n            THEN 1 END\n        ) AS total_employees_terminated, \n        COUNT(\n            CASE WHEN (e.termination_date > ms.week_start OR e.termination_date IS NULL) \n            AND e.hire_date <= ms.week_start \n            THEN 1 END\n        ) AS total_employees_init_date, \n        COUNT(\n            CASE WHEN (e.termination_date >= ms.week_end OR e.termination_date IS NULL) \n            AND e.hire_date < ms.week_end \n            THEN 1 END\n        ) AS total_employees_end_date \n    FROM \n        week_series ms \n    LEFT JOIN \n        active_employee_compress e ON e.hire_date < ms.week_end \n    WHERE \n        e.company NOT IN ('Farmers Select LLC (FS)','Select Services (SS)') \n    GROUP BY \n        ms.week_start, e.company\n), total_counts_month AS \n(\n    SELECT \n        ms.month_start, \n        e.company, \n        COUNT(\n            CASE WHEN e.termination_date >= ms.month_start \n            AND e.termination_date < ms.month_end \n            AND e.hire_date < ms.month_end \n            THEN 1 END\n        ) AS total_employees_terminated, \n        COUNT(\n            CASE WHEN (e.termination_date > ms.month_start OR e.termination_date IS NULL) \n            AND e.hire_date <= ms.month_start \n            THEN 1 END\n        ) AS total_employees_init_date, \n        COUNT(\n            CASE WHEN (e.termination_date >= ms.month_end OR e.termination_date IS NULL) \n            AND e.hire_date < ms.month_end \n            THEN 1 END\n        ) AS total_employees_end_date \n    FROM \n        month_series ms \n    LEFT JOIN \n        active_employee_compress e ON e.hire_date < ms.month_end \n    WHERE \n        e.company NOT IN ('Farmers Select LLC (FS)','Select Services (SS)') \n    GROUP BY \n        ms.month_start, e.company\n), kpi_weekly as\n(\n    SELECT \n        week_start AS date, \n        company, \n        (CAST(total_employees_terminated AS DOUBLE) / ((CAST(total_employees_init_date AS DOUBLE) + CAST(total_employees_end_date AS DOUBLE)) / 2.0))*100 AS value, \n        'weekly' AS frequency,\n        EXTRACT(month FROM week_start) as month,\n        EXTRACT(year FROM week_start) as year\n    FROM \n        total_counts_week \n    WHERE \n        total_employees_init_date > 0 \n        OR total_employees_end_date > 0 \n    ORDER BY \n        week_start, company\n), kpi_monthly as\n(\n    SELECT \n        month_start AS date, \n        company, \n        (CAST(total_employees_terminated AS DOUBLE) / ((CAST(total_employees_init_date AS DOUBLE) + CAST(total_employees_end_date AS DOUBLE)) / 2.0))*100 AS value, \n        'monthly' AS frequency,\n        EXTRACT(month FROM month_start) as month,\n        EXTRACT(year FROM month_start) as year\n    FROM \n        total_counts_month \n    WHERE \n        total_employees_init_date > 0 \n        OR total_employees_end_date > 0 \n    ORDER BY \n        month_start, company\n)\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_weekly\nUNION ALL\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_monthly\nORDER BY\n    year desc, month, frequency, date, company;", 'data_source': ['active_employee_compress'], 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'open_head_count_to_budget_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table_dwh': {'query': "WITH week_set as (\n    SELECT DATE_ADD(DATE_TRUNC('week', MIN(recruiting_start_date)), -1) AS first_of_week\n    FROM job_requisition_historical\n), month_set as (\n    SELECT DATE_TRUNC('month', MIN(recruiting_start_date)) AS first_of_month\n    FROM job_requisition_historical\n), week_series as\n(\n    SELECT\n    week_start,\n    DATE_ADD(week_start, 7) AS week_end\n    FROM (\n        SELECT EXPLODE(SEQUENCE(first_of_week, CURRENT_DATE(), INTERVAL 7 DAY)) AS week_start\n        FROM week_set\n    )\n), month_series AS\n(\n    SELECT\n        month_start,\n        add_months(month_start, 1) AS month_end\n    FROM (\n        SELECT explode(sequence(first_of_month, current_date(), interval 1 month)) AS month_start\n        FROM month_set\n    )\n), kpi_weekly as\n(\n    SELECT \n        ws.week_start as date,\n        e.job_requisition_primary_location as company,\n        COUNT(\n            CASE WHEN (e.close_or_fill_date >= ws.week_end OR e.close_or_fill_date IS NULL)\n            AND e.recruiting_start_date < ws.week_end \n            THEN 1 END\n        ) AS value,\n        'weekly' AS frequency,\n        EXTRACT(month FROM ws.week_start) as month,\n        EXTRACT(year FROM ws.week_start) as year\n    FROM \n        week_series ws \n    LEFT JOIN \n        job_requisition_historical e ON e.recruiting_start_date < ws.week_end \n    GROUP BY \n        ws.week_start, \n        e.job_requisition_primary_location\n), kpi_monthly as\n(\n    SELECT \n        ws.month_start as date,\n        e.job_requisition_primary_location as company,\n        COUNT(\n            CASE WHEN (e.close_or_fill_date >= ws.month_end OR e.close_or_fill_date IS NULL)\n            AND e.recruiting_start_date < ws.month_end \n            THEN 1 END\n        ) AS value,\n        'monthly' AS frequency,\n        EXTRACT(month FROM ws.month_start) as month,\n        EXTRACT(year FROM ws.month_start) as year\n    FROM \n        month_series ws \n    LEFT JOIN \n        job_requisition_historical e ON e.recruiting_start_date < ws.month_end \n    GROUP BY \n        ws.month_start, \n        e.job_requisition_primary_location\n)\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_weekly\nUNION ALL\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_monthly\nORDER BY\n    year desc, month desc, frequency , date desc, company;", 'data_source': ['job_requisition_historical'], 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'training_completion_rate_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table_dwh': {'query': "WITH week_set as (\n    SELECT DATE_ADD(DATE_TRUNC('week', MIN(training_start_date)), -1) AS first_of_week\n    FROM courses_historical_compress\n), month_set as (\n    SELECT DATE_TRUNC('month', MIN(training_start_date)) AS first_of_month\n    FROM courses_historical_compress\n), week_series as\n(\n    SELECT\n    week_start,\n    DATE_ADD(week_start, 7) AS week_end\n    FROM (\n        SELECT EXPLODE(SEQUENCE(first_of_week, CURRENT_DATE(), INTERVAL 7 DAY)) AS week_start\n        FROM week_set\n    )\n), month_series AS\n(\n    SELECT\n        month_start,\n        add_months(month_start, 1) AS month_end\n    FROM (\n        SELECT explode(sequence(first_of_month, current_date(), interval 1 month)) AS month_start\n        FROM month_set\n    )\n), courser_per_individual_company AS \n(\n    SELECT \n        TRIM(company_name) AS individual_user_worksite, ch.*\n    FROM \n        courses_historical_compress ch\n    LATERAL VIEW EXPLODE(SPLIT(company, ',')) exploded_table AS company_name\n), ids_for_the_period_week as \n(\n    SELECT\n        ms.week_start,\n        e.individual_user_worksite,\n        e.student_key\n    FROM\n        week_series ms\n    LEFT JOIN\n        courser_per_individual_company e ON (e.training_end_date < ms.week_end  AND e.training_start_date >= ms.week_start and e.training_start_date < ms.week_end)\n    GROUP BY\n        ms.week_start, e.individual_user_worksite, e.student_key\n), ids_for_the_period_month as \n(\n    SELECT\n        ms.month_start,\n        e.individual_user_worksite,\n        e.student_key\n    FROM\n        month_series ms\n    LEFT JOIN\n        courser_per_individual_company e ON (e.training_end_date < ms.month_end  AND e.training_start_date >= ms.month_start and e.training_start_date < ms.month_end)\n    GROUP BY\n        ms.month_start, e.individual_user_worksite, e.student_key\n),total_counts_month AS\n(\n    SELECT\n        ms.month_start,add_months(ms.month_start, 1) AS month_end,\n        e.individual_user_worksite,\n        COUNT(\n            CASE\n                WHEN e.training_start_date >= ms.month_start\n                 AND e.training_start_date < ms.month_end\n                 AND e.user_score >= e.passing_score\n                THEN 1\n            END\n        ) AS success,\n        COUNT(\n            CASE\n                WHEN (\n                    (e.training_start_date >= ms.month_start OR\n                    (e.training_start_date IS NULL AND e.student_key IN (SELECT student_key FROM ids_for_the_period_month idp WHERE idp.month_start = ms.month_start and idp.individual_user_worksite = e.individual_user_worksite )))\n                    AND (e.training_start_date < ms.month_end OR e.training_start_date IS NULL)\n                )\n                THEN 1\n            END\n        ) AS total\n    FROM\n        month_series ms\n    LEFT JOIN\n        courser_per_individual_company e ON (e.training_end_date < ms.month_end OR e.training_end_date IS NULL)\n    GROUP BY\n        ms.month_start, e.individual_user_worksite\n), total_counts_week AS\n(\n    SELECT\n        ms.week_start,date_add(week_start, 7) AS week_end,\n        e.individual_user_worksite,\n        COUNT(\n            CASE\n                WHEN e.training_start_date >= ms.week_start\n                 AND e.training_start_date < ms.week_end\n                 AND e.user_score >= e.passing_score\n                THEN 1\n            END\n        ) AS success,\n        COUNT(\n            CASE\n                WHEN (\n                    (e.training_start_date >= ms.week_start OR\n                    (e.training_start_date IS NULL AND e.student_key IN (SELECT student_key FROM ids_for_the_period_week idp WHERE idp.week_start = ms.week_start and idp.individual_user_worksite = e.individual_user_worksite )))\n                    AND (e.training_start_date < ms.week_end OR e.training_start_date IS NULL)\n                )\n                THEN 1\n            END\n        ) AS total\n    FROM\n        week_series ms\n    LEFT JOIN\n        courser_per_individual_company e ON (e.training_end_date < ms.week_end OR e.training_end_date IS NULL)\n    GROUP BY\n        ms.week_start, e.individual_user_worksite\n), kpi_monthly as\n(\nSELECT\n    month_start AS date,\n    individual_user_worksite as company,\n    (CAST(success AS DOUBLE) / CAST(total AS DOUBLE)) * 100 AS value,\n    'monthly' AS frequency,\n    EXTRACT(month FROM month_start) as month,\n    EXTRACT(year FROM month_start) as year\nFROM\n    total_counts_month\nWHERE\n    total > 0\nORDER BY\n    month_start, individual_user_worksite\n), kpi_weekly as\n(\nSELECT\n    week_start AS date,\n    individual_user_worksite as company,\n    (CAST(success AS DOUBLE) / CAST(total AS DOUBLE)) * 100 AS value,\n    'weekly' AS frequency,\n    EXTRACT(month FROM week_start) as month,\n    EXTRACT(year FROM week_start) as year\nFROM\n    total_counts_week\nWHERE\n    total > 0\nORDER BY\n    week_start, individual_user_worksite\n)\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_weekly\nUNION ALL\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_monthly\nORDER BY\n    year desc, month desc, frequency , date desc, company;", 'data_source': ['courses_historical_compress'], 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'complaints_absolute_count_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'of_complaints_weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}, {'missing_table_dwh': {'query': "WITH weeks AS (\n    SELECT DISTINCT date_format(date_add(date_trunc('week', date_add(created_date, 1)), -1), 'yyyy-MM-dd') as date\n    FROM complaints_daily\n),\nmonths AS (\n    SELECT DISTINCT date_format(date_trunc('month', created_date), 'yyyy-MM-dd') as date\n    FROM complaints_daily\n),\ncompanies AS (\n    SELECT 'MHF' AS company\n    UNION ALL SELECT 'SCS'\n    UNION ALL SELECT 'MHF - NL'\n    UNION ALL SELECT 'MHF - TO'\n),\nall_week_combinations AS (\n    SELECT w.date, c.company\n    FROM weeks w\n    CROSS JOIN companies c\n),\nall_month_combinations AS (\n    SELECT m.date, c.company\n    FROM months m\n    CROSS JOIN companies c\n),\ncomplaints_weekly AS (\n    SELECT \n        awc.date,\n        awc.company,\n        COALESCE(SUM(cd.complaints), 0) as value\n    FROM \n        all_week_combinations awc\n    LEFT JOIN complaints_daily cd\n        ON date_format(date_add(date_trunc('week', date_add(created_date, 1)), -1), 'yyyy-MM-dd') = awc.date\n        AND cd.company = awc.company\n        AND cd.category IN ('QUALITY', 'SERVICE')\n    GROUP BY \n        awc.date, awc.company\n),\ncomplaints_monthly AS (\n    SELECT \n        amc.date,\n        amc.company,\n        COALESCE(SUM(cd.complaints), 0) as value\n    FROM \n        all_month_combinations amc\n    LEFT JOIN complaints_daily cd\n        ON date_format(date_trunc('month', cd.created_date), 'yyyy-MM-dd') = amc.date\n        AND cd.company = amc.company\n        AND cd.category IN ('QUALITY', 'SERVICE')\n    GROUP BY \n        amc.date, amc.company\n),\nsum_weekly AS (\n    SELECT\n        date,\n        'MHF' AS company,\n        SUM(value) AS value\n    FROM complaints_weekly\n    WHERE company IN ('MHF','MHF - NL','MHF - TO')\n    GROUP BY date\n),\nsum_monthly AS (\n    SELECT\n        date,\n        'MHF' AS company,\n        SUM(value) AS value\n    FROM complaints_monthly\n    WHERE company IN ('MHF','MHF - NL','MHF - TO')\n    GROUP BY date\n)\nSELECT\n    cw.date,\n    CASE\n      WHEN cw.company = 'MHF' THEN sw.value\n      ELSE cw.value\n    END as value,\n    'weekly' as frequency,\n    CAST(SUBSTRING(cw.date, 6, 2) AS INT) as month,\n    CAST(SUBSTRING(cw.date, 1, 4) AS INT) as year,\n    cw.company\nFROM complaints_weekly cw\nLEFT JOIN sum_weekly sw\n  ON cw.date = sw.date AND cw.company = 'MHF'\nUNION ALL\nSELECT\n    cm.date,\n    CASE\n      WHEN cm.company = 'MHF' THEN sm.value\n      ELSE cm.value\n    END as value,\n    'monthly' as frequency,\n    CAST(SUBSTRING(cm.date, 6, 2) AS INT) as month,\n    CAST(SUBSTRING(cm.date, 1, 4) AS INT) as year,\n    cm.company\nFROM complaints_monthly cm\nLEFT JOIN sum_monthly sm\n  ON cm.date = sm.date AND cm.company = 'MHF'\nORDER BY company, year, month, frequency, date", 'data_source': ['complaints_daily'], 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'complaints_per_1m_lbs_produced_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'complaints_per_1m_lbs_produced_weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}, {'missing_table': {'kpi_table_name': 'complaints_per_10_mm_lbs_produced_weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}, {'missing_table': {'kpi_table_name': 'complaints_per_10mm_lbs_processed_weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}, {'missing_table_dwh': {'query': "WITH kpi_monthly AS\n(\nSELECT\n    date_format(date_trunc('month', production_date), 'yyyy-MM-dd') AS date,\n    SUM(complaints)/SUM(pounds_in_1m) AS value,\n    company,\n    'monthly' AS frequency,\n    EXTRACT(month FROM production_date) AS month,\n    EXTRACT(year FROM production_date) AS year\nFROM\n    pounds_in_1M_and_complaints\nGROUP BY \n    date_trunc('month', production_date), \n    company,\n    EXTRACT(month FROM production_date),\n    EXTRACT(year FROM production_date)\n), kpi_weekly AS\n(\nSELECT\n    date_format(date_add(date_trunc('week', date_add(production_date, 1)), -1), 'yyyy-MM-dd') as date, \n    SUM(complaints)/SUM(pounds_in_1m) AS value,\n    company,\n    'weekly' AS frequency,\n    EXTRACT(month FROM date_add(date_trunc('week', date_add(production_date, 1)), -1)) AS month,\n    EXTRACT(year FROM date_add(date_trunc('week', date_add(production_date, 1)), -1)) AS year\nFROM\n    pounds_in_1M_and_complaints\nGROUP BY \n    date_add(date_trunc('week', date_add(production_date, 1)), -1), \n    company,\n    EXTRACT(month FROM date_add(date_trunc('week', date_add(production_date, 1)), -1)),\n    EXTRACT(year FROM date_add(date_trunc('week', date_add(production_date, 1)), -1))\n)\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_weekly\nUNION ALL\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_monthly\nORDER BY\n    company, year, month, frequency, date;\n", 'data_source': ['pounds_in_1M_and_complaints'], 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'recall_count_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table': {'kpi_table_name': 'recall_count_monthly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'withdrawal_count_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table': {'kpi_table_name': 'withdrawal_count_monthly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'n_of_recordable_injuries_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'of_recordable_injuries_weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'lost_time_injury_rate_ltir_dart_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'lost_time_injury_rate_ltir_dart__weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'recordable_rate_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'recordable_rate_weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'customer_order_in_full_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table': {'kpi_table_name': 'customer_order_in_full_monthly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'customer_order_on_time_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table': {'kpi_table_name': 'customer_order_on_time_monthly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'monthly'}}, {'missing_table_dwh': {'query': "WITH kpi_monthly AS\n(\nSELECT\n    date_format(date_trunc('month', invoice_date), 'yyyy-MM-dd') AS date,\n    (sum(shipments_on_time)/cast(sum(shipments_on_time)+sum(shipments_late) as double)) as value,\n    company,\n    'monthly' AS frequency,\n    EXTRACT(month FROM invoice_date) AS month,\n    EXTRACT(year FROM invoice_date) AS year\nFROM\n    sales_shipments_daily\nGROUP BY \n    date_trunc('month', invoice_date), \n    company,\n    EXTRACT(month FROM invoice_date),\n    EXTRACT(year FROM invoice_date)\n), kpi_weekly AS\n(\nSELECT\n    date_format(date_add(date_trunc('week', date_add(invoice_date, 1)), -1), 'yyyy-MM-dd') as date, \n    (sum(shipments_on_time)/cast(sum(shipments_on_time)+sum(shipments_late) as double)) as value,\n    company,\n    'weekly' AS frequency,\n    EXTRACT(month FROM date_add(date_trunc('week', date_add(invoice_date, 1)), -1)) AS month,\n    EXTRACT(year FROM date_add(date_trunc('week', date_add(invoice_date, 1)), -1)) AS year\nFROM\n    sales_shipments_daily\nGROUP BY \n    date_add(date_trunc('week', date_add(invoice_date, 1)), -1), \n    company,\n    EXTRACT(month FROM date_add(date_trunc('week', date_add(invoice_date, 1)), -1)),\n    EXTRACT(year FROM date_add(date_trunc('week', date_add(invoice_date, 1)), -1))\n)\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_weekly\nUNION ALL\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_monthly\nORDER BY\n    company, year, month, frequency, date;\n", 'data_source': ['sales_shipments_daily'], 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'schedule_adherence_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table': {'kpi_table_name': 'schedule_adherence_monthly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'schedule_attainment_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table': {'kpi_table_name': 'schedule_attainment_monthly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'monthly'}}, {'missing_table_dwh': {'query': "WITH kpi_monthly AS\n(\nSELECT\n    date_format(date_trunc('month', production_date), 'yyyy-MM-dd') AS date,\n    CASE\n        WHEN sum(planned_work) != 0 THEN (sum(completed_work) / sum(planned_work))\n        ELSE 0\n    END as value,\n    company,\n    'monthly' AS frequency,\n    EXTRACT(month FROM production_date) AS month,\n    EXTRACT(year FROM production_date) AS year\nFROM\n    production_schedule_daily\nWHERE \n    routing_no not in ('CONTRACT BLENDING MH','NL-REBAG','NL-RELABEL','PILOTPROC','PLASMA','REBAG','RELABEL','TO-REBAG')\nGROUP BY \n    date_trunc('month', production_date), \n    company,\n    EXTRACT(month FROM production_date),\n    EXTRACT(year FROM production_date)\n), kpi_weekly AS\n(\nSELECT\n    date_format(date_add(date_trunc('week', date_add(production_date, 1)), -1), 'yyyy-MM-dd') as date, \n    CASE\n        WHEN sum(planned_work) != 0 THEN (sum(completed_work) / sum(planned_work))\n        ELSE 0\n    END as value,\n    company,\n    'weekly' AS frequency,\n    EXTRACT(month FROM date_add(date_trunc('week', date_add(production_date, 1)), -1)) AS month,\n    EXTRACT(year FROM date_add(date_trunc('week', date_add(production_date, 1)), -1)) AS year\nFROM\n    production_schedule_daily\nWHERE \n    routing_no not in ('CONTRACT BLENDING MH','NL-REBAG','NL-RELABEL','PILOTPROC','PLASMA','REBAG','RELABEL','TO-REBAG')\nGROUP BY \n    date_add(date_trunc('week', date_add(production_date, 1)), -1), \n    company,\n    EXTRACT(month FROM date_add(date_trunc('week', date_add(production_date, 1)), -1)),\n    EXTRACT(year FROM date_add(date_trunc('week', date_add(production_date, 1)), -1))\n)\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_weekly\nUNION ALL\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_monthly\nORDER BY\n    company, year, month, frequency, date;\n", 'data_source': ['production_schedule_daily'], 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'shrink_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table': {'kpi_table_name': 'shrink_monthly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'monthly'}}, {'missing_table_dwh': {'query': "WITH kpi_monthly AS\n(\nSELECT\n    date_format(date_trunc('month', start_date), 'yyyy-MM-dd') AS date,\n    CASE\n        WHEN sum(consumptionQty) != 0  THEN 1 - sum(outputQty)/sum(consumptionQty) \n        ELSE 0\n    END as value,\n    company,\n    'monthly' AS frequency,\n    EXTRACT(month FROM start_date) AS month,\n    EXTRACT(year FROM start_date) AS year\nFROM\n    pounds_in_out_daily\nWHERE \n    routing_no not in ('CONTRACT BLENDING MH','NL-REBAG','NL-RELABEL','PILOTPROC','PLASMA','REBAG','RELABEL','TO-REBAG')\nGROUP BY \n    date_trunc('month', start_date), \n    company,\n    EXTRACT(month FROM start_date),\n    EXTRACT(year FROM start_date)\n), kpi_weekly AS\n(\nSELECT\n    date_format(date_add(date_trunc('week', date_add(start_date, 1)), -1), 'yyyy-MM-dd') as date, \n    CASE\n        WHEN sum(consumptionQty) != 0  THEN 1 - sum(outputQty)/sum(consumptionQty) \n        ELSE 0\n    END as value,\n    company,\n    'weekly' AS frequency,\n    EXTRACT(month FROM date_add(date_trunc('week', date_add(start_date, 1)), -1)) AS month,\n    EXTRACT(year FROM date_add(date_trunc('week', date_add(start_date, 1)), -1)) AS year\nFROM\n    pounds_in_out_daily\nWHERE \n    routing_no not in ('CONTRACT BLENDING MH','NL-REBAG','NL-RELABEL','PILOTPROC','PLASMA','REBAG','RELABEL','TO-REBAG')\nGROUP BY \n    date_add(date_trunc('week', date_add(start_date, 1)), -1), \n    company,\n    EXTRACT(month FROM date_add(date_trunc('week', date_add(start_date, 1)), -1)),\n    EXTRACT(year FROM date_add(date_trunc('week', date_add(start_date, 1)), -1))\n)\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_weekly\nUNION ALL\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_monthly\nORDER BY\n    company, year, month, frequency, date;\n", 'data_source': ['pounds_in_out_daily'], 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'cost_per_cwt_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'cost_per_cwt_weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'cost_per_pound_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'cost_per_pound_weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}, {'missing_table_dwh': {'query': "WITH kpi_monthly AS\n(\nSELECT\n    date_format(date_trunc('month', production_date), 'yyyy-MM-dd') AS date,\n    (sum(sum_cost_amount_actual)/sum(total_pounds)) as value,\n    company,\n    'monthly' AS frequency,\n    EXTRACT(month FROM production_date) AS month,\n    EXTRACT(year FROM production_date) AS year\nFROM\n    kpi_cpp_by_loc\nGROUP BY \n    date_trunc('month', production_date), \n    company,\n    EXTRACT(month FROM production_date),\n    EXTRACT(year FROM production_date)\n), kpi_weekly AS\n(\nSELECT\n    date_format(date_add(date_trunc('week', date_add(production_date, 1)), -1), 'yyyy-MM-dd') as date, \n    (sum(sum_cost_amount_actual)/sum(total_pounds)) as value,\n    company,\n    'weekly' AS frequency,\n    EXTRACT(month FROM date_add(date_trunc('week', date_add(production_date, 1)), -1)) AS month,\n    EXTRACT(year FROM date_add(date_trunc('week', date_add(production_date, 1)), -1)) AS year\nFROM\n    kpi_cpp_by_loc\nGROUP BY \n    date_add(date_trunc('week', date_add(production_date, 1)), -1), \n    company,\n    EXTRACT(month FROM date_add(date_trunc('week', date_add(production_date, 1)), -1)),\n    EXTRACT(year FROM date_add(date_trunc('week', date_add(production_date, 1)), -1))\n)\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_weekly\nUNION ALL\nSELECT\n    date,\n    value,\n    frequency,\n    month,\n    year,\n    company\nFROM kpi_monthly\nORDER BY\n    company, year, month, frequency, date;", 'data_source': ['kpi_cpp_by_loc'], 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'cost_per_pound_of_solids_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'cost_per_pound_of_solids_weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}]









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
    total_table = kpi_updated

    for table in information['tables']:
        if table.get('missing_table'):
            print(f"Antes de missing_table table = {table['missing_table']['kpi_table_name']}")
            kpi_missing_frequency = glueContext.create_dynamic_frame.from_catalog(
                database=table['missing_table']['schema'], table_name=table['missing_table']['kpi_table_name'],
                transformation_ctx="kpi_table_core")

            sql_missing_updated = f'''
    
            select date,
                   value,
                   company,
                   '{table["missing_table"]["frequency"]}' as frequency,
                    year(date) AS year,
                    month(date) AS month       
                from table_name_ 
            '''

            table_to_add = spark_data_t.sparkSqlQuery(query=sql_missing_updated,
                                                         mapping={"table_name_": kpi_missing_frequency},
                                                         transformation_ctx="clean_procedures")



        elif table.get('missing_table_dwh'):
            print(f"Antes de missing_table_dwh table = {table['missing_table_dwh']['query']}")

            aux_mapping_2 = {key: table_mapping[key] for key in table['missing_table_dwh']['data_source']}
            missing_table_dwh = spark_data_t.sparkSqlQuery(query=table['missing_table_dwh']['query'],
                                                           mapping=aux_mapping_2,
                                                           transformation_ctx="kpi_table")
            del aux_mapping_2
            print(f"Antes de missing_table_dwh_sql = {table['missing_table_dwh']['query']}")
            missing_table_dwh_sql = f'''
                            
                            select date,
                                   value,
                                   company,
                                   '{table["missing_table_dwh"]["frequency"]}' as frequency,
                                    year(date) AS year,
                                    month(date) AS month   
                                from table_name_ 
                                where frequency = '{table['missing_table_dwh']['frequency']}'
                            '''

            table_to_add = spark_data_t.sparkSqlQuery(query=missing_table_dwh_sql,
                                                                   mapping={"table_name_": missing_table_dwh},
                                                                   transformation_ctx="kpi_table")
        else:
            raise Exception('There is no data source')

        total_table = spark_data_t.sparkUnion(unionType="ALL",
                                              mapping={"source1": total_table,
                                                       "source2": table_to_add},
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

    disntint_company = """
                   SELECT DISTINCT company FROM table_name_
                   
                   """
    disntint_company_table = spark_data_t.sparkSqlQuery(query=disntint_company,
                                                mapping={"table_name_": total_table},
                                                transformation_ctx="clean_procedures")
    all_db_companies = (
        disntint_company_table.toDF()
        .rdd.flatMap(lambda x: x)
        .collect()
    )

    base_companies_set = set([c.lower() for c in companies_for_sql])
    missing_companies = [
        c for c in all_db_companies if c.lower() not in base_companies_set
    ]

    # Paso 3: Une todas para generar el unionsql
    companies_for_sql = companies_for_sql + missing_companies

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

    sql_goals_added = f'''

    WITH desired_kpi AS (
        SELECT kpi_name
        FROM kpi_map
        WHERE table_name = '{information['kpi_table']['kpi_table_name']}'
    ),
    
    goals_filtered AS (
        SELECT g.date, g.company, g.value AS goal_value, g.kpi_name
        FROM goals g
        INNER JOIN desired_kpi k
            ON g.kpi_name = k.kpi_name
        WHERE LOWER(g.production_line) LIKE '%location_summary%'
    )
    
    SELECT
        mt.*,
        CASE 
          WHEN mt.frequency = 'monthly' THEN gf.goal_value
          ELSE NULL
        END AS goal_value
    FROM mi_tabla mt
    LEFT JOIN goals_filtered gf
        ON mt.date = gf.date
        AND mt.company = gf.company
    ORDER BY mt.date, mt.company

    '''

    goals_added_table = spark_data_t.sparkSqlQuery(query=sql_goals_added,
                                                         mapping={"mi_tabla": period_time_colum_table,
                                                                  "kpi_map": table_mapping['kpi_goals_tables_calc'],
                                                                  "goals": table_mapping['goals']},
                                                         transformation_ctx="clean_procedures")

    get_upload_data = GetAndUploadData(glue_job, {}, {})
    get_upload_data.upload_data_one_file(goals_added_table,
                                         f"{information['bucket_data']['path']}{information['kpi_table']['kpi_table_name']}",
                                         information['bucket_data']['bucket_name'],
                                         f"{information['kpi_table']['kpi_table_name']}.parquet")
