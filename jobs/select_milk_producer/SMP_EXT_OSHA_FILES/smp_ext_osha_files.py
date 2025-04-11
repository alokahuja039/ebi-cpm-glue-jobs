import re
import sys
import json
from datetime import datetime

from awsglue.utils import getResolvedOptions
from awsglue import DynamicFrame
from common.tools.init_job import InitGlueJob
from common.process_data.data_process import GetAndUploadData
from pyspark.sql.functions import lit, col, regexp_replace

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


# example config
#data = [
#    {"files_to_merge": [
#        {
#            "from_source": "smp/tmp/data/KPIS/CDF OSHA.xlsm",
#            "bucket_name": "ebi-pro-config-data"
#        },
#        {
#            "from_source": "smp/tmp/data/KPIS/CDFSW OSHA.xlsm",
#            "bucket_name": "ebi-pro-config-data"
#        },
#
#        {
#            "from_source": "smp/tmp/data/KPIS/SCS La Crosse OSHA.xlsm",
#            "bucket_name": "ebi-pro-config-data"
#        }
#    ],
#        "output": {"bucket_name": "ebi-pro-raw-data",
#                   "output_path": "smp/data/smp_osha_file/"}}]
for args in data:
    logger.info(str(args))
    files_to_merge = args['files_to_merge']
    merged_file_output = args['output']
    args['JOB_NAME'] = job_name
    glue_job.args = args
    dataframes = []
    for file in files_to_merge:
        excel_file_path = f"s3://{file['bucket_name']}/{file['from_source']}"
        sheet = "OSHA Data"
        df = spark.read.format("com.crealytics.spark.excel") \
            .option("dataAddress", f"'{sheet}'!A1") \
            .option("header", "false") \
            .option("useHeader", "false") \
            .option("inferSchema", "true") \
            .load(excel_file_path)
        # df.show()
        company_name = df.collect()[0][0]
        print(f"Texto en la celda combinada: {company_name}")

        df = spark.read.format("com.crealytics.spark.excel") \
            .option("dataAddress", f"'{sheet}'!A6") \
            .option("header", "false") \
            .option("useHeader", "false") \
            .option("inferSchema", "true") \
            .load(excel_file_path)
        df_headers = spark.read.format("com.crealytics.spark.excel") \
            .option("dataAddress", f"'{sheet}'!A3") \
            .option("header", "false") \
            .option("useHeader", "false") \
            .option("inferSchema", "true") \
            .load(excel_file_path)

        rows = df_headers.take(2)
        print(f"headers: \n{rows}")
        new_column_names = []
        i = 0
        category_global = None
        for category, name in zip(rows[0], rows[1]):

            if i == 0:
                new_column_name = "date"
                new_column_names.append(new_column_name)
            if category is not None:
                category_global = category
            new_column_name = f"{category_global}_{name}"
            new_column_name = re.sub(r"[^0-9a-zA-Z$]+", "_", new_column_name).lower()
            new_column_names.append(new_column_name)
            i = i + 1
        print(f"Nuevas columnas: {new_column_names}")

        select_expr = [f"`{old}` as `{new}`" for old, new in zip(df.columns, new_column_names)]
        df = df.selectExpr(*select_expr)
        print(f"Expresion para select: {select_expr}")
        pivot_categories = df.columns[1:]

        for column in pivot_categories:
            df = df.withColumn(
                column,
                col(column).cast("double")
            )
        print(f"pivot_categories: \n{df.show()}")
        melted_df = df.select('date', *pivot_categories).withColumn("Company", lit(company_name))
        print(f"melted_df con date: \n{melted_df}")
        dataframes.append(melted_df)

    unified_df = reduce(lambda a, b: a.union(b), dataframes)
    print(f"unified_df dataframe: \n{unified_df}")
    output_path = f"{merged_file_output['output_path']}occupational_health_and_safety/year={tdy_year}/month={tdy_month}/day={tdy_day}/"
    GetAndUploadData.delete_info_s3(merged_file_output['bucket_name'], output_path)
    get_upload_data = GetAndUploadData(glue_job, {}, {})
    unified_df = DynamicFrame.fromDF(unified_df, glue_job.glue_context, "df_cont")
    get_upload_data.upload_data_one_file(unified_df, output_path, merged_file_output['bucket_name'],
                                         "occupational_health_and_safety.parquet",coalesce=False)