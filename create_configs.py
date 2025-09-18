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
        kpi_dict['tables'] = []
        if row[2] != '':
            list_tables = row[2].split(";")
            for table in list_tables:
                miss = {'missing_table':{
                    "kpi_table_name": f'{table}{row[3].lower()}',
                    "schema": "smp_core_kpi_file_master",
                    "frequency": row[3],
                    }
                }
                kpi_dict['tables'].append(miss)
        if row[4] != '':
            list_tables = row[4].split("[<>]")
            for table in list_tables:
                miss2 = {'missing_table_dwh': {
                    "query": f"s3://ebi-pro-config-data/smp/conf/KPIS/queries_m_w_freq/{row[0].replace('company', 'spark')}.txt",
                    "data_source": [row[5]],
                    "frequency": row[6],
                }}

                kpi_dict['tables'].append(miss2)

        kpi_dict['bucket_data']={
            "path": "smp/data/KPIS_DATA/",
            "bucket_name": "ebi-pro-master-data"
        }
        array.append(kpi_dict)
    print(array)