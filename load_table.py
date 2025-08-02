import pandas as pd
import sqlalchemy
from sqlalchemy import create_engine, text
import pymysql
import psycopg2
import sys, ssl
from datetime import date, datetime, timedelta
import calendar
# from requests.auth import HTTPBasicAuth
# import requests
import re 
#from urllib.parse import quote_plus
import urllib.parse
import subprocess

def main():
    if len(sys.argv) != 2:
        #print("❌ Please provide exactly one argument (1–9).")
        print("Please provide exactly one argument (1–9).")
        sys.exit(1)

    try:
        param = int(sys.argv[1])
    except ValueError:
        #print("❌ Argument must be an integer.")
        print("Argument must be an integer.")
        sys.exit(1)

    if 1 <= param <= 8:
        #print(f"✅ Parameter {param} received. Proceeding with main logic...")
        print(f"Parameter {param} received. Proceeding with main logic...")
        # Place your logic for 1–8 here
        # Example:
        # run_etl_process(param)
    elif param == 9:
        #print("🔁 Triggering etl_load_core.py with argument 9...")
        print("Triggering etl_load_core.py with argument 9...")
        subprocess.run(["python", "etl_load_core.py", "9"], check=True)
    else:
        #print("❌ Invalid parameter. Allowed values are 1–9.")
        print("Invalid parameter. Allowed values are 1–9.")
        sys.exit(1)


def read_from_sap_odata(view_path, cred):
    import urllib3
    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

    if 'opu/odata/sap' in view_path.lower():
        full_url = cred['host'].rstrip('/') + '/' + view_path.lstrip('/')
    else:
        full_url = cred['host'].rstrip('/') + "/opu/odata/sap/" + view_path.strip('/')

    username = cred['username']
    password = cred['password']

    try:
        response = requests.get(
            full_url,
            auth=HTTPBasicAuth(username, password),
            headers={"Accept": "application/json"},
            verify=False
        )
        response.raise_for_status()
        data = response.json()

        #print("Top-level keys in OData response:", list(data.keys()))

        results = data.get('d', {}).get('results')
        if not isinstance(results, list):
            raise ValueError("Expected a list of records in 'd.results', got: " + str(type(results)))

        cleaned_records = [{k: v for k, v in record.items() if k != '__metadata'} for record in results]

        return pd.DataFrame(cleaned_records)

    except Exception as e:
        raise RuntimeError(f"Failed to fetch CDS data from {full_url}: {e}")
    

def infer_table_name_from_sap_odata_path(view_path):
    """
    Extracts the CDS service name from a typical OData CDS URL path.
    Example: '/sap/opu/odata/sap/ZMM_PROCUREMENT_SRV/mchSet?$format=json'
    will return 'ZMM_PROCUREMENT_SRV'
    """
    print ("view_path",view_path)
    match = re.search(r"/sap/opu/odata/sap/([^/]+)/", view_path, re.IGNORECASE)
    if match:
        return match.group(1).lower()
    else:
        return "sap_odata_table"
    
def calculate_next_execution_date(current_date, frequency):
    freq = frequency.upper()
    if freq == 'DAILY':
        return current_date + timedelta(days=1)
    elif freq == 'WEEKLY':
        return current_date + timedelta(weeks=1)
    elif freq == 'MONTHLY':
        next_month = current_date.month % 12 + 1
        year = current_date.year + (current_date.month // 12)
        day = min(current_date.day, calendar.monthrange(year, next_month)[1])
        return date(year, next_month, day)
    elif freq == 'QRTRLY':
        next_month = current_date.month + 3
        year = current_date.year + (next_month - 1) // 12
        month = (next_month - 1) % 12 + 1
        day = min(current_date.day, calendar.monthrange(year, month)[1])
        return date(year, month, day)
    elif freq == 'YEARLY':
        return date(current_date.year + 1, current_date.month, current_date.day)
    else:
        return current_date + timedelta(days=1)  # Default fallback

def mark_as_loaded(metadata_engine, srctbl_id, rec_count, ref_frequency):
    today = date.today()
    next_exec = calculate_next_execution_date(today, ref_frequency)

    query = text("""
        INSERT INTO execution_track (EXECUTION_DT, SRCTBL_ID, COMPLETE_TRACK, REC_LOAD_COUNT, LAST_EXEC_DT, NEXT_EXEC_DT)
        VALUES (:today, :srctbl_id, 'Y', :rec_count, :today, :next_exec)
        ON DUPLICATE KEY UPDATE 
            COMPLETE_TRACK = 'Y',
            REC_LOAD_COUNT = :rec_count,
            LAST_EXEC_DT = :today,
            NEXT_EXEC_DT = :next_exec
    """)
    with metadata_engine.begin() as conn:
        conn.execute(query, {
            "today": today,
            "srctbl_id": srctbl_id,
            "rec_count": rec_count,
            "next_exec": next_exec
        })


def get_db_engine(db_info):

    #ssl_args = {
    #    'ssl': {
    #        'ca': r'E:\Programs\ssl\fullchain.pem',
    #        'cert_reqs': ssl.CERT_NONE, 
    #        'check_hostname': False
    #    }
    #}

    db_type = db_info['db_type'].lower()
    if db_type == 'postgre':
        conn_str = f"postgresql+psycopg2://{db_info['username']}:{db_info['password']}@{db_info['host']}/{db_info['database']}"
    elif db_type == 'mysql':
        conn_str = f"mysql+pymysql://{db_info['username']}:{db_info['password']}@{db_info['host']}:{db_info['port']}/{db_info['database']}"
    #elif db_type == 'mysql_wh':
    elif db_type == 'aws-mysql':
        conn_str = f"mysql+pymysql://{db_info['username']}:{db_info['password']}@{db_info['host']}/{db_info['database']}"
    elif db_type == 'aws_vms':
        conn_str = f"mysql+pymysql://{db_info['username']}:{db_info['password']}@{db_info['host']}/{db_info['database']}"
    elif db_type == 'mysql-ptp':
        conn_str = f"mysql+pymysql://{db_info['username']}:{db_info['password']}@{db_info['host']}/{db_info['database']}"

    else:
        raise ValueError(f"Unsupported database type: {db_type}")
    if db_type == 'mysql-ptp':
        #return create_engine(conn_str,connect_args=ssl_args)
        return create_engine(conn_str)
    else:
        return create_engine(conn_str)


def fetch_credentials(metadata_engine, db_type):
    query = f"""
        SELECT * FROM database_cred
        WHERE LOWER(db_type) = LOWER('{db_type}')
        LIMIT 1
    """
    df = pd.read_sql(query, metadata_engine)
    if df.empty:
        raise ValueError(f"No credentials found for db_type: {db_type}")
    return df.iloc[0].to_dict()


def is_already_loaded(metadata_engine, srctbl_id):
    today = date.today().isoformat()
    query = text("""
        SELECT NEXT_EXEC_DT 
        FROM execution_track
        WHERE SRCTBL_ID = :srctbl_id 
          AND NEXT_EXEC_DT > :today
        LIMIT 1
    """)
    with metadata_engine.connect() as conn:
        result = conn.execute(query, {"today": today, "srctbl_id": srctbl_id}).fetchone()
    if result:
        return True, result[0]
    else:
        return False, None




def main(datasrc_id):
    #metadata_conn_str = "mysql+pymysql://admin:Qsys160w@database-stg.c560swayadiu.eu-north-1.rds.amazonaws.com:3306/etl"
    metadata_conn_str = "mysql+pymysql://root:Qsys160w@localhost:3306/etl_config"
    metadata_engine = create_engine(metadata_conn_str)

    query = f"SELECT * FROM srctbl_info WHERE DATASRC_ID = {datasrc_id}"
    srctbl_info_df = pd.read_sql(query, metadata_engine)

    if srctbl_info_df.empty:
        print(f"No tables found for DATASRC_ID = {datasrc_id}")
        return

    for _, row in srctbl_info_df.iterrows():
        srctbl_id = row['SRCTBL_ID']
        skip, next_exec_dt = is_already_loaded(metadata_engine, srctbl_id)
        if skip:
            #print(f"⏭️  Skipping SRCTBL_ID {srctbl_id} (next load scheduled for {next_exec_dt})")
            print(f"Skipping SRCTBL_ID {srctbl_id} (next load scheduled for {next_exec_dt})")
            continue

        src_db_type = row['SRC_DATABASE']
        tgt_db_type = row['TGT_DATABASE']
        src_schema = row['SRC_SCHEMA']
        tgt_schema = row['TGT_SCHEMA']
        src_table = row['SRC_TABLENAME']
        tgt_table = row['TGT_TABLENAME']

        try:
            src_cred = fetch_credentials(metadata_engine, src_db_type)
            tgt_cred = fetch_credentials(metadata_engine, tgt_db_type)

            if src_db_type.lower() != 'sap-odata':
                src_engine = get_db_engine(src_cred)
            tgt_engine = get_db_engine(tgt_cred)

            if tgt_schema.upper() == 'INFER_SRC':
                tgt_schema = src_schema.strip()
            if tgt_table.upper() == 'INFER_SRC':
                tgt_table = src_table.strip()
                if src_db_type.lower() == 'sap-odata':
                    tgt_table = infer_table_name_from_sap_odata_path(src_table)
                    print("Target Tablename:",tgt_table)
                

            if src_db_type.lower() == 'sap-odata':
                df = read_from_sap_odata(src_table, src_cred)
            else:
                src_query = f"SELECT * FROM {src_table}"
                df = pd.read_sql(src_query, src_engine)

            df.to_sql(name=tgt_table, con=tgt_engine, schema=tgt_schema, if_exists='replace', index=False)
            if src_db_type.lower() == 'sap-odata':
                #print(f"✅ Loaded {len(df)} rows from {src_table} to {tgt_schema}.{tgt_table}")
                print(f"Loaded {len(df)} rows from {src_table} to {tgt_schema}.{tgt_table}")
            else:
                #print(f"✅ Loaded {len(df)} rows from {src_schema}.{src_table} to {tgt_schema}.{tgt_table}")
                print(f"Loaded {len(df)} rows from {src_schema}.{src_table} to {tgt_schema}.{tgt_table}")

            #mark_as_loaded(metadata_engine, srctbl_id)
            rec_count = len(df)
            ref_freq = row.get("REF_FRQNCY", "DAILY")
            mark_as_loaded(metadata_engine, srctbl_id, rec_count, ref_freq)

        except Exception as e:
            #print(f"❌ Error processing {src_schema}.{src_table}: {e}")
            print(f"Error processing {src_schema}.{src_table}: {e}")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: python etl_loader.py <DATASRC_ID>")
        sys.exit(1)

    try:
        datasrc_id = int(sys.argv[1])
    except ValueError:
        print("DATASRC_ID must be an integer.")
        sys.exit(1)

    main(datasrc_id)