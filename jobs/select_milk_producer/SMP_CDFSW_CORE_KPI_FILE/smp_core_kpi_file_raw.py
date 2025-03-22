import sys
import json
from datetime import datetime
import re

from awsglue.utils import getResolvedOptions
from awsglue import DynamicFrame
from common.mastering.mastering_process import GetAndUploadMaster
from common.tools.init_job import InitGlueJob
from common.process_data.data_process import GetAndUploadData
from common.tools.data_spark import SparkDataTransformation
from pyspark.sql.functions import lit, expr, to_date, when, col, regexp_replace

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
        # Attempt to cast as integer for Excel serial date
        serial = int(value)
        return datetime.fromordinal(datetime(1900, 1, 1).toordinal() + serial - 2)
    except ValueError:
        # If not convertible to int, assume string date format
        return value
    except TypeError:
        # If not convertible to int, assume string date format
        return value



data = [
    {"files_to_merge": [
        {
            "from_source": "smp/tmp/data/KPIS/Retail Butter KPIs_CDF Southwest.xlsx",
            "bucket_name": "ebi-pro-config-data"
        },
        {
            "from_source": "smp/tmp/data/KPIS/Select Core KPIs_CDF Coopersville_v7.xlsx",
            "bucket_name": "ebi-pro-config-data"
        },

        {
            "from_source": "smp/tmp/data/KPIS/Select Core KPIs_CDF Southwest_v7.xlsx",
            "bucket_name": "ebi-pro-config-data"
        }
    ],
        "output": {"bucket_name": "ebi-pro-raw-data",
                   "output_path": "smp/data/core_kpi_file/"}}]
for args in data:
    frequency_dataframes = {
    }
    # args = json.loads(args)
    logger.info(str(args))
    files_to_merge=args['files_to_merge']
    merged_file_output=args['output']
    args['JOB_NAME'] = job_name
    glue_job.args = args
    for file in files_to_merge:
        file = json.loads(file)
        excel_file_path = f"s3://{file['bucket_name']}/{file['from_source']}"
        company_sheet = "Company Location for Workbook"
        sheets = ['Weekly', 'Monthly']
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
                .option("dataAddress", f"'{sheet}'!A1") \
                .option("header", "false") \
                .option("useHeader", "false") \
                .option("inferSchema", "true") \
                .load(excel_file_path)

            # print(f"Texto sheet: {sheet}")
            # Extract the column headers from the first row
            header_row = df.first()
            new_column_names = [str(convert_date(c)) for c in header_row]
            # print("Original columns:", df.columns)
            df = spark.createDataFrame(df.tail(df.count() - 1), df.schema)

            select_expr = [f"`{old}` as `{new}`" for old, new in zip(df.columns, new_column_names)]
            df = df.selectExpr(*select_expr)
            print("Original new:", df.columns)
            # df.show()
            pivot_categories = df.columns[3:]  # Date columns

            for column in pivot_categories:
                df = df.withColumn(
                    column,
                    col(column).cast("double")
                )
            df.show()
            # Reshape the DataFrame to long format
            df = df.filter(df[f'{sheet} Metric'].isNotNull())
            df = df.filter(~col(f'{sheet} Metric').contains("None"))
            df = df.withColumn(f'{sheet} Metric', regexp_replace(f'{sheet} Metric', "[^0-9a-zA-Z$]+", "_"))

            melted_df = df.select(f'`{sheet} Metric`', *pivot_categories) \
                .to_pandas_on_spark() \
                .set_index(f'{sheet} Metric') \
                .T \
                .reset_index() \
                .to_spark()
            print("nuevo dataframe")
            for column in melted_df.columns[1:]:

                kpi_name = column
                kpi_df = melted_df.selectExpr(['index as date', f'`{kpi_name}` as value']).withColumn("Company",
                                                                                                      lit(company_name))
                key_name = f'`{kpi_name}_{sheet}`'
                if not frequency_dataframes.get(key_name):
                    frequency_dataframes[key_name] = [kpi_df]
                else:
                    frequency_dataframes[key_name].append(kpi_df)

    # Combine dataframes per frequency into single dataframes
    for freq, dfs in frequency_dataframes.items():
        if dfs:
            unified_df = reduce(lambda a, b: a.union(b), dfs)
            frequency_dataframes[freq] = unified_df
            # Save or further process
            output_path = f"{merged_file_output['output_path']}{freq.replace('`', '')}/year={tdy_year}/month={tdy_month}/day={tdy_day}/"
            get_upload_data = GetAndUploadData(glue_job, {}, {})
            unified_df = DynamicFrame.fromDF(unified_df, glue_job.glue_context, "df_cont")
            get_upload_data.upload_data_one_file(unified_df, output_path, merged_file_output['bucket_name'],
                                                 f"{freq.replace('`', '')}.parquet")
