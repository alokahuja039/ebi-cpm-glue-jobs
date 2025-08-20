import csv

with open('/home/erodriguez-laptop/Downloads/template_config.csv', newline='', encoding='utf-8') as f:
    reader = csv.reader(f)
    next(reader)
    array = []
    for row in reader:
        kpi_dict ={"kpi_table": {
                "kpi_table_name": row[0],
                "schema": "smp_pro_kpis",
                "frequency": row[1],
            }}
        if row[2] != '':
            kpi_dict['missing_table']={
                "kpi_table_name": row[2],
                "schema": "smp_core_kpi_file_master",
                "frequency": row[3],
            }
        if row[4] != '':
            kpi_dict['missing_table_dwh']= {
                "query": row[4].replace('"""',""),
                "data_source": [row[5]],
                "frequency": row[6],
            }

        kpi_dict['bucket_data']={
            "path": "smp/data/KPIS_DATA/",
            "bucket_name": "ebi-pro-master-data"
        }
        array.append(kpi_dict)
    print(array)