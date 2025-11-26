"""
**************************************************************************************
Application     : gc-batch
Program Name : gc_avis_import.py     
Description     : Monthly point import from AVIS
Inserts new records into gc_point table.    

Created By:      Tirumala Ch
Creation Date:   24-Aug-2023
Input Parameters:       
    
Revision History :-
26-Nov-2025      : Modified to support both 10-digit and 16-digit member IDs.
                 Added normalization logic and per-record error handling.

**************************************************************************************
"""
import datetime
import os
import sys
import cx_Oracle
import boto3
path = os.path.dirname(__file__)[:os.path.dirname(__file__).find("python")]+"python/common"
sys.path.insert(0,path)
import g_database_utilities
import g_batch_utilities
import dataservices_utils
import g_encryption_utilities
import g_point_utilities
import traceback

logger = g_batch_utilities.getLogger()

INSERT_FREQUENCY       = 1
JOB_CODE               = 'gc_m_avis_import'
RULE_TYPE              = 'GC_POINT'
APP_PATH               = 'point-partner/'
TEMP_PATH              = '/tmp/'
DATA_DIRECTORY         = 'avis-data'
TRF_DIRECTORY          = "/in/"
FILE_EXTENTION         = r'^bestwest.*.txt*'
BUCKET_NAME            = os.environ.get('BATCH_S3_BUCKET')[5:]
db_user_login          = None

logger.info(f"Bucket Name : {BUCKET_NAME}")

REGION = os.getenv(
    key='BW_BATCH_REGION',
    default='us-west-2'
)
s3 = boto3.client('s3', REGION)

# ******************* NEW FUNCTION ******************* #
def to_full_member_id(raw_id, prefix):
    """
    Normalizes a raw member ID to the full 16-digit format.
    - If 16 digits, returns as-is.
    - If 10 digits, prepends the configured prefix.
    - Otherwise, raises a ValueError.
    """
    if len(raw_id) == 16:
        return raw_id
    elif len(raw_id) == 10:
        return prefix + raw_id
    else:
        raise ValueError(f"Invalid member ID length: {len(raw_id)}. Must be 10 or 16 characters.")

# ******************* MODIFIED FUNCTION ******************* #
def add_record(oracle_conn, input_file):
    global point_records
    try:
        process_transactions(oracle_conn, input_file)
    except Exception as e:
        logger.error(f"Error processing file : {str(e)}")
        raise

# ******************* MODIFIED FUNCTION ******************* #
def process_transactions(oracle_conn, input_file):
    # Retrieve the prefix for 10-digit member IDs from the database lookup.
    member_id_prefix = g_batch_utilities.get_lookup_value(oracle_conn, 'GC_M_AVIS_IMPORT', 'PROGRAM', 'MEMBER_ID_PREFIX')
    logger.info(f"Using Member ID prefix for 10-digit IDs: {member_id_prefix}")
    dom_reg_points          = g_batch_utilities.get_lookup_value(oracle_conn, 'GC_M_AVIS_IMPORT', 'PROGRAM', 'DOM_REGULAR_POINTS')
    dom_bonus_points        = g_batch_utilities.get_lookup_value(oracle_conn, 'GC_M_AVIS_IMPORT', 'PROGRAM', 'DOM_BONUS_POINTS')
    dom_new_bonus_points    = g_batch_utilities.get_lookup_value(oracle_conn, 'GC_M_AVIS_IMPORT', 'PROGRAM', 'DOM_NEW_BONUS_POINTS')
    insert_index = 0
    # Use enumerate to track line number for improved logging
    for line_num, line in enumerate(input_file, 1):
        if not line.startswith('D'):
            continue
        
        raw_member_id = '' # Initialize in case of error before assignment
        try:
            # Step 1: Read the 1-17 region and strip it
            raw_member_id = line[1:17].strip()
            
            # Step 2: Normalize the ID using the new function
            normalized_member_id = to_full_member_id(raw_member_id, member_id_prefix)

            # --- Rest of the line parsing ---
            last_name       = line[17:47].strip()
            first_name      = line[47:48].strip()
            checkin_date   = datetime.datetime.strptime(line[48:54].strip(), '%y%m%d')
            checkout_date    = datetime.datetime.strptime(line[54:60].strip(), '%y%m%d')
            vendor_reference      = line[60:70].strip()
            bonus_ind       = line[77:79].strip()
            number_of_nights   = (checkout_date - checkin_date).days
            regular_points   = dom_reg_points
            if bonus_ind == 'D':
                bonus_points = dom_bonus_points
            elif bonus_ind == 'EE':
                bonus_points = dom_new_bonus_points
            else:
                bonus_points = 0
            transaction_date = g_batch_utilities.getDateTimeNow().date()
            
            # Use the normalized member ID in the record
            point_record = {"member_id": normalized_member_id, "last_name":last_name, "first_name": first_name, "check_out_date": checkout_date, "check_in_date": checkin_date, "entry_user" : db_user_login, "source_type" : "Partner",
                            "vendor_reference": vendor_reference, "regular_points": regular_points, "bonus_points": bonus_points, "number_of_nights": number_of_nights, "source_code": "#AVIS", "transaction_date": transaction_date}
            
            insert_index += 1
            g_point_utilities.process_point_record(oracle_conn, point_record, job_jrnl_id, JOB_CODE, insert_index+1)

        except Exception as e:
            # NEW: If normalization or any other step fails for a single record, log it in detail and skip.
            logger.error(
                (
                    (
                        (
                            f'==============SKIPPING RECORD==============\n'
                            + f'Error processing line {line_num}. Raw Member ID was "{raw_member_id}".\n'
                            + f'Exception raised was {e}\n'
                            + f'Traceback is \n******\n {traceback.format_exc()}\n'
                        )
                        + '====================================='
                    )
                )
            )
            continue # Move to the next line in the file
    
try:
    db_user = dataservices_utils.get_substitution_value(os.environ.get('DbUser', 'gc_misbt'))
    oracle_auth, oracle_auth_display = g_database_utilities.get_database_credentials(db_user)
    oracle_conn = cx_Oracle.connect(oracle_auth) 
    logger.info(f"Database version is {oracle_conn.version} Client version is {cx_Oracle.clientversion()}")
    logger.info(f"Oracle database connection is {oracle_auth_display}\n")
    db_user_login = g_database_utilities.get_db_user(oracle_conn)
    
    data_map = g_batch_utilities.get_batch_init(oracle_conn, JOB_CODE, RULE_TYPE)
    dbfield_map = data_map['init_field_map']
    init_data_row = data_map['init_data_list'][0]
    job_jrnl_id = init_data_row[dbfield_map['JOB_JRNL_ID']]

    s3_file = (f"{APP_PATH}{DATA_DIRECTORY}{TRF_DIRECTORY}")
    logger.info(f"File on S3 bucket: {s3_file}")
    dataservices_utils.download_file(BUCKET_NAME,TEMP_PATH, FILE_EXTENTION, s3_file)
    logger.info(f"File downloaded from S3 Bucket : s3://{BUCKET_NAME}/{s3_file} to {TEMP_PATH} ")
    partner_key = os.environ.get('PartnerGpgKey')
    AVIS_FILES = dataservices_utils.read_files(TEMP_PATH, FILE_EXTENTION)

    # ******************* Main Logic ******************* #

    for file in AVIS_FILES:
        file_name = os.path.basename(file)
        decrypted_file_name = file_name
        if file_name.endswith('pgp'):
            decrypted_file_name = file_name.split('.txt')[0]+'.txt'
            g_encryption_utilities.gpg_decrypt_file(file_name, decrypted_file_name, partner_key)
        decrypted_file_name = f"/tmp/{decrypted_file_name}"
        try:
            with open(decrypted_file_name, "r") as input_file:
                logger.info(f'Processing file : {decrypted_file_name}, job_jrnl_id : {job_jrnl_id}')
                line = input_file.readline()
                if line and line.upper().startswith("VOL") and input_file.readline().upper().startswith("HDR1AVISFEED"):
                    add_record(oracle_conn, input_file)
                dataservices_utils.upload_file(BUCKET_NAME,
                            f"{decrypted_file_name}", 
                            90,
                            f"{APP_PATH}{DATA_DIRECTORY}")
                dataservices_utils.upload_file(BUCKET_NAME,
                            f"{decrypted_file_name}", 
                            90,
                            f"{APP_PATH}{DATA_DIRECTORY}/processed")
                s3.delete_object(Bucket=BUCKET_NAME, Key=(s3_file+file_name))
                oracle_conn.commit()
        except Exception as e:
            logger.error(f"Error processing file : {str(e)}")
            raise 

except Exception as exInst:
    logger.error(
        (
            (
                (
                    f'==============ERROR==============Exception raised was {exInst}\n'
                    + f'Traceback is \n******\n {traceback.format_exc()}\n'
                )
                + f'exc_info is \n******\n {sys.exc_info()}\n'
            )
            + '====================================='
        )
    )
    raise Exception(exInst)
finally:
    if 'oracle_conn' in locals():
        oracle_conn.close()
        del oracle_conn
    logger.info("Job finished.")           