import sys
import json
from datetime import datetime
import re

from awsglue.utils import getResolvedOptions

from common.mastering.mastering_process import GetAndUploadMaster
from common.tools.init_job import InitGlueJob
from common.process_data.data_process import GetAndUploadData
from common.tools.data_spark import SparkDataTransformation
from pyspark.sql.functions import lit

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

frequency_dataframes = {
    'Weekly': [],
    'Monthly': []
}
data = [{
    "from_source": "s3://ebi-pro-config-data/smp/tmp/data/KPIS/Retail Butter KPIs_CDF Southwest.xlsx",
    "bucket_name": "ebi-pro-config-data"
},
    {
        "from_source": "s3://ebi-pro-config-data/smp/tmp/data/KPIS/Select Core KPIs_CDF Coopersville_v7.xlsx",
        "bucket_name": "ebi-pro-config-data"
    },

    {
        "from_source": "s3://ebi-pro-config-data/smp/tmp/data/KPIS/Select Core KPIs_CDF Southwest_v7.xlsx",
        "bucket_name": "ebi-pro-config-data"
    }
]
for args in data:
    # args = json.loads(args)
    logger.info(str(args))
    args['JOB_NAME'] = job_name
    glue_job.args = args
    excel_file_path = args['from_source']
    master_bucket = args['bucket_name']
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
    print(f"Texto en la celda combinada: {company_name}")
    for sheet in sheets:
        df = spark.read.format("com.crealytics.spark.excel") \
            .option("dataAddress", f"'{sheet}'!A1") \
            .option("header", "false") \
            .option("useHeader", "false") \
            .option("inferSchema", "true") \
            .load(excel_file_path)
        print(f"Texto sheet: {sheet}")
        # Extract the column headers from the first row
        header_row = df.first()
        new_column_names = [str(c) for c in header_row]
        print("Original columns:", df.columns)
        df = spark.createDataFrame(df.tail(df.count()-1), df.schema)

        select_expr = [f"`{old}` as `{new}`" for old, new in zip(df.columns, new_column_names)]
        df = df.selectExpr(*select_expr)
        print("Original new:", df.columns)
        df.show()
        pivot_categories = df.columns[3:]  # Date columns
        pivot_categories = [f"`{colum}`" for colum in pivot_categories]
        # Reshape the DataFrame to long format
        melted_df = df.select(f'{sheet} Metric', *pivot_categories) \
            .withColumn("Company", lit(company_name)) \
            .selectExpr(f'{sheet} Metric', 'stack(' + str(len(pivot_categories)) + ', ' +
                        ', '.join([f"'{col}', `{col}`" for col in pivot_categories]) +
                        ') as (Date, Value)', 'Company')

        # Append to results
        frequency_dataframes[sheet].append(melted_df)

# Combine dataframes per frequency into single dataframes
for freq, dfs in frequency_dataframes.items():
    if dfs:
        unified_df = reduce(lambda a, b: a.union(b), dfs)
        frequency_dataframes[freq] = unified_df
        # Save or further process
        output_path = f"s3://ebi-pro-config-data/smp/data/output/{freq}/"
        unified_df.write.mode("overwrite").parquet(output_path)
        unified_df.show()  # Or perform any other processing

        # Escribe en el catálogo de datos de Glue o en S3/parquet