import re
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
            "table_name": "kpi_format",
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


arr_info = [{'kpi_table': {'kpi_table_name': 'asset_utilization_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table': {'kpi_table_name': 'asset_utilization_24_7_365__monthly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'monthly'}}, {'missing_table_dwh': {'query': 's3://ebi-pro-config-data/smp/conf/KPIS/queries_m_w_freq/asset_utilization_spark.txt', 'data_source': ['production_time_sum'], 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'performance_precursor_to_oee_lbs_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'performance_precursor_to_oee__weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}, {'missing_table_dwh': {'query': 's3://ebi-pro-config-data/smp/conf/KPIS/queries_m_w_freq/performance_precursor_to_oee_lbs_spark.txt', 'data_source': ['production_target_daily'], 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'performance_precursor_to_oee_units_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table_dwh': {'query': 's3://ebi-pro-config-data/smp/conf/KPIS/queries_m_w_freq/performance_precursor_to_oee_units_spark.txt', 'data_source': ['labor_and_pounds_per_day'], 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'pounds_per_labor_hour_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table': {'kpi_table_name': 'pounds_per_labor_hour_retail__monthly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'monthly'}}, {'missing_table_dwh': {'query': 's3://ebi-pro-config-data/smp/conf/KPIS/queries_m_w_freq/pounds_per_labor_hour_spark.txt', 'data_source': ['labor_and_pounds_per_day'], 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'n_of_loads_total_butter_produced_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table': {'kpi_table_name': 'of_loads_total_butter_produced_monthly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'n_of_loads_total_cream_load_outs_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table': {'kpi_table_name': 'of_loads_total_cream_load_outs_monthly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'n_of_loads_total_milk_received_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table': {'kpi_table_name': 'of_loads_total_milk_received_monthly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'branding_blending_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table_dwh': {'query': 's3://ebi-pro-config-data/smp/conf/KPIS/queries_m_w_freq/branding_blending_spark.txt', 'data_source': ['kpi_counts_types'], 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'canning_units_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table_dwh': {'query': 's3://ebi-pro-config-data/smp/conf/KPIS/queries_m_w_freq/canning_units_spark.txt', 'data_source': ['kpi_counts_types'], 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'large_pack_lbs_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table_dwh': {'query': 's3://ebi-pro-config-data/smp/conf/KPIS/queries_m_w_freq/large_pack_lbs_spark.txt', 'data_source': ['kpi_counts_types'], 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'lbs_milk_processed_labor_hour_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table': {'kpi_table_name': 'lbs_milk_processed_labor_hour_monthly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'less_than_truckload_shipments_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'small_pack_units_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table_dwh': {'query': 's3://ebi-pro-config-data/smp/conf/KPIS/queries_m_w_freq/small_pack_units_spark.txt', 'data_source': ['kpi_counts_types'], 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'small_pack_lbs_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table_dwh': {'query': 's3://ebi-pro-config-data/smp/conf/KPIS/queries_m_w_freq/small_pack_lbs_spark.txt', 'data_source': ['kpi_counts_types'], 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'small_pack_pouching_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table_dwh': {'query': 's3://ebi-pro-config-data/smp/conf/KPIS/queries_m_w_freq/small_pack_pouching_spark.txt', 'data_source': ['kpi_counts_types'], 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'employee_retention_rate_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table_dwh': {'query': 's3://ebi-pro-config-data/smp/conf/KPIS/queries_m_w_freq/employee_retention_rate_spark.txt', 'data_source': ['active_employee_compress'], 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'employee_turnover_rate_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table_dwh': {'query': 's3://ebi-pro-config-data/smp/conf/KPIS/queries_m_w_freq/employee_turnover_rate_spark.txt', 'data_source': ['active_employee_compress'], 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'open_head_count_to_budget_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table_dwh': {'query': 's3://ebi-pro-config-data/smp/conf/KPIS/queries_m_w_freq/open_head_count_to_budget_spark.txt', 'data_source': ['job_requisition_historical'], 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'training_completion_rate_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table_dwh': {'query': 's3://ebi-pro-config-data/smp/conf/KPIS/queries_m_w_freq/training_completion_rate_spark.txt', 'data_source': ['courses_historical_compress'], 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'complaints_absolute_count_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'of_complaints_weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}, {'missing_table_dwh': {'query': 's3://ebi-pro-config-data/smp/conf/KPIS/queries_m_w_freq/complaints_absolute_count_spark.txt', 'data_source': ['complaints_daily'], 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'complaints_per_1m_lbs_produced_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'complaints_per_1m_lbs_produced_weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}, {'missing_table': {'kpi_table_name': 'complaints_per_10_mm_lbs_produced_weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}, {'missing_table': {'kpi_table_name': 'complaints_per_10mm_lbs_processed_weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}, {'missing_table_dwh': {'query': 's3://ebi-pro-config-data/smp/conf/KPIS/queries_m_w_freq/complaints_per_1m_lbs_produced_spark.txt', 'data_source': ['pounds_in_1M_and_complaints'], 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'recall_count_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table': {'kpi_table_name': 'recall_count_monthly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'withdrawal_count_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table': {'kpi_table_name': 'withdrawal_count_monthly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'n_of_recordable_injuries_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'of_recordable_injuries_weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'lost_time_injury_rate_ltir_dart_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'lost_time_injury_rate_ltir_dart__weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'recordable_rate_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'recordable_rate_weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'customer_order_in_full_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table': {'kpi_table_name': 'customer_order_in_full_monthly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'customer_order_on_time_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table': {'kpi_table_name': 'customer_order_on_time_monthly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'monthly'}}, {'missing_table_dwh': {'query': 's3://ebi-pro-config-data/smp/conf/KPIS/queries_m_w_freq/customer_order_on_time_spark.txt', 'data_source': ['sales_shipments_daily'], 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'schedule_adherence_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table': {'kpi_table_name': 'schedule_adherence_monthly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'schedule_attainment_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table': {'kpi_table_name': 'schedule_attainment_monthly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'monthly'}}, {'missing_table_dwh': {'query': 's3://ebi-pro-config-data/smp/conf/KPIS/queries_m_w_freq/schedule_attainment_spark.txt', 'data_source': ['production_schedule_daily'], 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'shrink_company', 'schema': 'smp_pro_kpis', 'frequency': 'weekly'}, 'tables': [{'missing_table': {'kpi_table_name': 'shrink_monthly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'monthly'}}, {'missing_table_dwh': {'query': 's3://ebi-pro-config-data/smp/conf/KPIS/queries_m_w_freq/shrink_spark.txt', 'data_source': ['pounds_in_out_daily'], 'frequency': 'monthly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'cost_per_cwt_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'cost_per_cwt_weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'cost_per_pound_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'cost_per_pound_weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}, {'missing_table_dwh': {'query': 's3://ebi-pro-config-data/smp/conf/KPIS/queries_m_w_freq/cost_per_pound_spark.txt', 'data_source': ['kpi_cpp_by_loc'], 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'cost_per_pound_of_solids_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'cost_per_pound_of_solids_weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'mw_complaints_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'mw_complaints_weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'mw_rejections_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'mw_rejections_weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'sw_complaints_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'sw_complaints_weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'sw_rejections_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'sw_rejections_weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'mw_pickup_on_time_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'mw_pickup_on_time_weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'mw_delivery_on_time_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'mw_delivery_on_time_weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'mw_tanker_fill_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'mw_tanker_fill_weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'mw_avg_load_weight_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'mw_avg_load_weight_weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'sw_pickup_on_time_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'sw_pickup_on_time_weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'sw_delivery_on_time_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'sw_delivery_on_time_weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'sw_tanker_fill_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'sw_tanker_fill_weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'sw_avg_load_weight_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'sw_avg_load_weight_weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'mw_cost_cwt__company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'mw_cost_cwt__weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'mw_cost_mile_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'mw_cost_mile_weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'mw_cost_load_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'mw_cost_load_weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'mw_avg_miles_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'mw_avg_miles_weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'sw_cost_cwt__company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'sw_cost_cwt__weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'sw_cost_mile_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'sw_cost_mile_weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'sw_cost_load_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'sw_cost_load_weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'sw_avg_miles_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'sw_avg_miles_weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'mw_volume_m_lbs__company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'mw_volume_m_lbs__weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'mw_loads_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'mw_loads_weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'sw_volume_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'sw_volume_weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': 'sw_loads_company', 'schema': 'smp_pro_kpis', 'frequency': 'monthly'}, 'tables': [{'missing_table': {'kpi_table_name': 'sw_loads_weekly', 'schema': 'smp_core_kpi_file_master', 'frequency': 'weekly'}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': '', 'schema': 'smp_pro_kpis', 'frequency': ''}, 'tables': [], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': '', 'schema': 'smp_pro_kpis', 'frequency': ''}, 'tables': [], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': '', 'schema': 'smp_pro_kpis', 'frequency': ''}, 'tables': [], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': '', 'schema': 'smp_pro_kpis', 'frequency': ''}, 'tables': [], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': '', 'schema': 'smp_pro_kpis', 'frequency': ''}, 'tables': [], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': '', 'schema': 'smp_pro_kpis', 'frequency': ''}, 'tables': [], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': '', 'schema': 'smp_pro_kpis', 'frequency': ''}, 'tables': [], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': '', 'schema': 'smp_pro_kpis', 'frequency': ''}, 'tables': [], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': '', 'schema': 'smp_pro_kpis', 'frequency': ''}, 'tables': [], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': '', 'schema': 'smp_pro_kpis', 'frequency': ''}, 'tables': [], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': '', 'schema': 'smp_pro_kpis', 'frequency': ''}, 'tables': [], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': '', 'schema': 'smp_pro_kpis', 'frequency': ''}, 'tables': [], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': '', 'schema': 'smp_pro_kpis', 'frequency': ''}, 'tables': [], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': '', 'schema': 'smp_pro_kpis', 'frequency': ''}, 'tables': [], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': '', 'schema': 'smp_pro_kpis', 'frequency': ''}, 'tables': [], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': '', 'schema': 'smp_pro_kpis', 'frequency': ''}, 'tables': [], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': '', 'schema': 'smp_pro_kpis', 'frequency': ''}, 'tables': [], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': '', 'schema': 'smp_pro_kpis', 'frequency': ''}, 'tables': [{'missing_table': {'kpi_table_name': 'employee_retention_rate_', 'schema': 'smp_core_kpi_file_master', 'frequency': ''}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': '', 'schema': 'smp_pro_kpis', 'frequency': ''}, 'tables': [], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': '', 'schema': 'smp_pro_kpis', 'frequency': ''}, 'tables': [], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': '', 'schema': 'smp_pro_kpis', 'frequency': ''}, 'tables': [], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': '', 'schema': 'smp_pro_kpis', 'frequency': ''}, 'tables': [], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': '', 'schema': 'smp_pro_kpis', 'frequency': ''}, 'tables': [], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': '', 'schema': 'smp_pro_kpis', 'frequency': ''}, 'tables': [], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': '', 'schema': 'smp_pro_kpis', 'frequency': ''}, 'tables': [], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': '', 'schema': 'smp_pro_kpis', 'frequency': ''}, 'tables': [{'missing_table': {'kpi_table_name': 'open_head_count_to_budget_', 'schema': 'smp_core_kpi_file_master', 'frequency': ''}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': '', 'schema': 'smp_pro_kpis', 'frequency': ''}, 'tables': [], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': '', 'schema': 'smp_pro_kpis', 'frequency': ''}, 'tables': [], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': '', 'schema': 'smp_pro_kpis', 'frequency': ''}, 'tables': [{'missing_table': {'kpi_table_name': 'quality_complaints_', 'schema': 'smp_core_kpi_file_master', 'frequency': ''}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': '', 'schema': 'smp_pro_kpis', 'frequency': ''}, 'tables': [{'missing_table': {'kpi_table_name': 'quality_incidents_', 'schema': 'smp_core_kpi_file_master', 'frequency': ''}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': '', 'schema': 'smp_pro_kpis', 'frequency': ''}, 'tables': [], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': '', 'schema': 'smp_pro_kpis', 'frequency': ''}, 'tables': [], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': '', 'schema': 'smp_pro_kpis', 'frequency': ''}, 'tables': [], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': '', 'schema': 'smp_pro_kpis', 'frequency': ''}, 'tables': [], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': '', 'schema': 'smp_pro_kpis', 'frequency': ''}, 'tables': [{'missing_table': {'kpi_table_name': 'service_complaints_', 'schema': 'smp_core_kpi_file_master', 'frequency': ''}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': '', 'schema': 'smp_pro_kpis', 'frequency': ''}, 'tables': [], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}, {'kpi_table': {'kpi_table_name': '', 'schema': 'smp_pro_kpis', 'frequency': ''}, 'tables': [{'missing_table': {'kpi_table_name': 'training_completion_rate_', 'schema': 'smp_core_kpi_file_master', 'frequency': ''}}], 'bucket_data': {'path': 'smp/data/KPIS_DATA/', 'bucket_name': 'ebi-pro-master-data'}}]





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

            text_df = spark.read.text(table['missing_table_dwh']['query'])
            SqlQuery1 = ' '.join(row['value'] for row in text_df.collect())
            SqlQuery1 = re.sub('\n', ' ', SqlQuery1)
            SqlQuery1 = re.sub('\s+', ' ', SqlQuery1)
            print(SqlQuery1)

            aux_mapping_2 = {key: table_mapping[key] for key in table['missing_table_dwh']['data_source']}
            missing_table_dwh = spark_data_t.sparkSqlQuery(query=SqlQuery1,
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
    elif information['kpi_table']['kpi_table_name'][:3].lower() in ['mw_','sw_']:
        companies_for_sql = ['SMP Logistics']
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
        SELECT kpi_name, production_line
        FROM kpi_map
        WHERE table_name = '{information['kpi_table']['kpi_table_name']}'
    ),
    
    goals_filtered AS (
        SELECT g.date, g.company, g.value AS goal_value, g.kpi_name
        FROM goals g
        INNER JOIN desired_kpi k
            ON g.kpi_name = k.kpi_name
           AND LOWER(g.production_line) = LOWER(k.production_line)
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


    format_and_decimal_sql= f"""
    SELECT 
        LOWER(unit_of_measurement) AS unit_of_measurement, 
        n_decimals,
        type_op
    FROM kpi_format
    WHERE table_name = '{information['kpi_table']['kpi_table_name']}'
    LIMIT 1
"""

    format_and_decimal_table = spark_data_t.sparkSqlQuery(query=format_and_decimal_sql,
                                                   mapping={"kpi_format": table_mapping['kpi_format']},
                                                   transformation_ctx="clean_procedures")

    format_row= format_and_decimal_table.toDF().collect()[0]
    is_percent = 'percentage' in format_row['unit_of_measurement']
    n_decimals = format_row['n_decimals']

    if is_percent and n_decimals is not None:
        value_expr = f"ROUND(mt.value * 100, {n_decimals}) AS value"
        goal_value_expr = f"ROUND(mt.goal_value * 100, {n_decimals}) AS goal_value"
    elif is_percent:
        value_expr = "mt.value * 100 AS value"
        goal_value_expr = "mt.goal_value * 100 AS goal_value"
    elif n_decimals is not None:
        value_expr = f"ROUND(mt.value, {n_decimals}) AS value"
        goal_value_expr = f"ROUND(mt.goal_value, {n_decimals}) AS goal_value"
    else:
        value_expr = "mt.value AS value"
        goal_value_expr = "mt.goal_value AS goal_value"

    df= goals_added_table.toDF()
    columns = df.columns




    select_parts = []

    for col in columns:
        if col == "value":
            select_parts.append(value_expr)
        elif col == "goal_value":
            select_parts.append(goal_value_expr)
        else:
            select_parts.append(col)

    final_select = ',\n    '.join(select_parts)

    sql_format = f'''

        WITH chosen_format AS (
            SELECT *
            FROM kpi_format
            WHERE table_name = '{information['kpi_table']['kpi_table_name']}'
            LIMIT 1
        ),
        vars AS (
            SELECT
              CASE WHEN LOWER(unit_of_measurement) LIKE '%percentage%' THEN 1 ELSE 0 END AS is_percent,
              n_decimals
            FROM chosen_format
        )
        SELECT
        {final_select}
        FROM main_table_with_goals mt
        CROSS JOIN vars v


    '''

    formated_table = spark_data_t.sparkSqlQuery(query=sql_format,
                                                   mapping={"kpi_format": table_mapping['kpi_format'],
                                                            "main_table_with_goals": goals_added_table },
                                                   transformation_ctx="clean_procedures")


    value_expr = """
    CASE
                WHEN mt.time_period = 'currentmonth'
                     AND mt.value IS NULL
                     AND (SELECT type_op FROM type_selection) = 'sum'
                THEN ws.weeks_sum
                
                    WHEN mt.time_period = 'currentmonth'
                     AND mt.value IS NULL
                     AND (SELECT type_op FROM type_selection) = 'division'
                THEN ws.weeks_avg
    
                ELSE mt.value
            END AS value
        """

    select_parts = []

    for col in columns:
        if col == "value":
            select_parts.append(value_expr)
        else:
            select_parts.append(f'mt.{col}')

    final_select = ',\n    '.join(select_parts)

    sql_format = f'''
        WITH 
        weekly_sums AS (
            SELECT 
                company,
                SUM(value) AS weeks_sum,
                AVG(value) AS weeks_avg
            FROM main_table_formatted
            WHERE time_period IN ('week1', 'week2', 'week3', 'week4', 'week5')
            GROUP BY company
        )
        
        SELECT
            {final_select}
        FROM main_table_formatted mt
        LEFT JOIN weekly_sums ws
          ON mt.company = ws.company
    '''

    formated_sum_val_table = spark_data_t.sparkSqlQuery(query=sql_format,
                                                   mapping={"type_selection": format_and_decimal_table,
                                                            "main_table_formatted": formated_table },
                                                   transformation_ctx="clean_procedures")
    if information['kpi_table']['kpi_table_name'] in ['employee_turnover_rate_company', 'employee_retention_rate_company']:

        value_expr = """
            CASE 
                WHEN mt.time_period IN ('week1','week2','week3','week4','week5')
                THEN
                    COALESCE(
                        MAX(CASE WHEN mt.time_period = 'currentmonth' THEN mt.value END) 
                            OVER (PARTITION BY mt.company),
                        mt.value  
                    )
                ELSE mt.value
            END AS value
            """


        select_parts = []

        for col in columns:
            if col == "value":
                select_parts.append(value_expr)
            else:
                select_parts.append(f'mt.{col}')

        final_select = ',\n    '.join(select_parts)


        sql_format = f'''
            SELECT {final_select}
            FROM main_table_formatted mt
        '''
        formated_sum_val_table = spark_data_t.sparkSqlQuery(query=sql_format,
                                                            mapping={
                                                                     "main_table_formatted": formated_table},
                                                            transformation_ctx="clean_procedures")

    get_upload_data = GetAndUploadData(glue_job, {}, {})
    get_upload_data.upload_data_one_file(formated_sum_val_table,
                                         f"{information['bucket_data']['path']}{information['kpi_table']['kpi_table_name']}",
                                         information['bucket_data']['bucket_name'],
                                         f"{information['kpi_table']['kpi_table_name']}.parquet")
