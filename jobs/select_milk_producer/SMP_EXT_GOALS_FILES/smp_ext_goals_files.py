import sys
import json
from datetime import datetime

from awsglue.utils import getResolvedOptions
from awsglue import DynamicFrame
from common.tools.init_job import InitGlueJob
from common.process_data.data_process import GetAndUploadData
from pyspark.sql.functions import lit, col, regexp_replace, concat

from functools import reduce

args = getResolvedOptions(sys.argv, ['JOB_NAME', 'configuration'])

job_name = args['JOB_NAME']
args = json.loads(args['configuration'])
args['JOB_NAME'] = job_name

glue_job = InitGlueJob(args['JOB_NAME'], args, corrected=True)
spark = glue_job.spark_session
logger = glue_job.glue_context.get_logger()

data = args['data']

tdy_date = datetime.today()
tdy_year = tdy_date.year
tdy_month = str(tdy_date.month).zfill(2)
tdy_day = str(tdy_date.day).zfill(2)


def convert_date(value):
    try:
        serial = int(value)
        return datetime.fromordinal(datetime(1900, 1, 1).toordinal() + serial - 2)
    except ValueError:
        return value
    except TypeError:
        return value


#example config
#data = [
#    {"files_to_merge": [
#        {
        #            "from_source": "smp/tmp/data/KPIS/Retail Butter KPIs_CDF Southwest.xlsx",
        #    "bucket_name": "ebi-pro-config-data"
        #},
        #{
        #    "from_source": "smp/tmp/data/KPIS/Select Core KPIs_CDF Coopersville_v7.xlsx",
        #    "bucket_name": "ebi-pro-config-data"
        #},
        #
        #{
        #    "from_source": "smp/tmp/data/KPIS/Select Core KPIs_CDF Southwest_v7.xlsx",
        #    "bucket_name": "ebi-pro-config-data"
        #}
    #],
        #    "output": {"bucket_name": "ebi-pro-raw-data",
#          "output_path": "smp/data/core_kpi_file/"}}]
for args in data:
    frequency_dataframes = []
    logger.info(str(args))
    files_to_merge = args['files_to_merge']
    merged_file_output = args['output']
    args['JOB_NAME'] = job_name
    glue_job.args = args
    for file in files_to_merge:
        excel_file_path = f"s3://{file['bucket_name']}/{file['from_source']}"
        company_sheet = "Company Location for Workbook"
        sheets = ['Goals']
        df = spark.read.format("com.crealytics.spark.excel") \
            .option("dataAddress", f"'{company_sheet}'!A1") \
            .option("header", "false") \
            .option("useHeader", "false") \
            .option("inferSchema", "true") \
            .load(excel_file_path)
        df.show()
        company_name = df.collect()[0][0]
        # print(f"Texto en la celda combinada: {company_name}")
        for sheet in sheets:
            df = spark.read.format("com.crealytics.spark.excel") \
                .option("dataAddress", f"'{sheet}'!A2") \
                .option("header", "false") \
                .option("useHeader", "false") \
                .option("inferSchema", "true") \
                .load(excel_file_path)
            df_headers = spark.read.format("com.crealytics.spark.excel") \
                .option("dataAddress", f"'{sheet}'!A1") \
                .option("header", "false") \
                .option("useHeader", "false") \
                .option("inferSchema", "true") \
                .load(excel_file_path)


            header_row = df_headers.first()
            new_column_names = [str(convert_date(c)) for c in header_row]

            select_expr = [f"`{old}` as `{new}`" for old, new in zip(df.columns, new_column_names)]
            df = df.selectExpr(*select_expr)

            pivot_categories = df.columns[3:]

            for column in pivot_categories:
                df = df.withColumn(
                    column,
                    col(column).cast("double")
                )
            sheet = sheet.replace('s','')
            df = df.filter(df[f'{sheet} Metric'].isNotNull())
            df = df.filter(~col(f'{sheet} Metric').contains("None"))
            df = df.withColumn(f"{sheet} Metric", concat(col("Production Line"), lit("separe"), col(f"{sheet} Metric")))
            df = df.withColumn(f'{sheet} Metric', regexp_replace(f'{sheet} Metric', "[^0-9a-zA-Z$]+", "_"))
            df = df.filter(df[f'{sheet} Metric'].isNotNull())
            df = df.filter(~col(f'{sheet} Metric').contains("None"))


            melted_df = df.select(f'`{sheet} Metric`', *pivot_categories) \
                .to_pandas_on_spark() \
                .set_index(f'{sheet} Metric') \
                .T \
                .reset_index() \
                .to_spark()
            for column in melted_df.columns[1:]:
                names_data = column.split("separe")
                production_line = names_data[0]
                kpi_name = names_data[1]
                kpi_df = melted_df.selectExpr(['index as date', f'`{column}` as value']).withColumn("Company",
                                                                                                      lit(company_name)).withColumn("kpi_name",
                                                                                                      lit(kpi_name)).withColumn("production_line",
                                                                                                      lit(production_line))
                kpi_df = kpi_df.filter(kpi_df['value'].isNotNull())

                frequency_dataframes.append(kpi_df)



    unified_df = reduce(lambda a, b: a.union(b), frequency_dataframes)
    output_path = f"{merged_file_output['output_path']}goals/year={tdy_year}/month={tdy_month}/day={tdy_day}/"
    GetAndUploadData.delete_info_s3(merged_file_output['bucket_name'], output_path)
    get_upload_data = GetAndUploadData(glue_job, {}, {})
    unified_df = DynamicFrame.fromDF(unified_df, glue_job.glue_context, "df_cont")
    get_upload_data.upload_data_one_file(unified_df, output_path, merged_file_output['bucket_name'],
                                         "goals.parquet", coalesce=False)