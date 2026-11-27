#!/bin/bash
# Database settings
DB_NAME="<dbname>"
DB_USER="user"
DB_HOST="hostname"
DB_TABLE="twomass.psc"
DB_PASSWORD="password"


# Log file path
LOG_FILE="/root/2mass/index_creation.log"

# Create one index and record the elapsed time
create_index() {
    local index_name=$1
    local index_command=$2

    echo "[$(date +"%Y-%m-%d %H:%M:%S")] Starting index: $index_name" | tee -a $LOG_FILE
    START_TIME=$(date +%s)

    PGPASSWORD=$DB_PASSWORD psql -h "$DB_HOST" -U "$DB_USER" -d "$DB_NAME" -c "$index_command" 2>&1 | tee -a $LOG_FILE

    END_TIME=$(date +%s)
    DURATION=$((END_TIME - START_TIME))

    echo "[$(date +"%Y-%m-%d %H:%M:%S")] Index $index_name created in $DURATION seconds." | tee -a $LOG_FILE
}



# Indexes to create
create_index "ra_dec_idx" "CREATE INDEX ra_dec_idx ON $DB_TABLE (q3c_ang2ipix(ra, decl));"
create_index "designation_idx" "CREATE INDEX designation_idx ON $DB_TABLE (designation);"
create_index "j_m_idx" "CREATE INDEX j_m_idx ON $DB_TABLE (j_m);"
create_index "h_m_idx" "CREATE INDEX h_m_idx ON $DB_TABLE (h_m);"
create_index "k_m_idx" "CREATE INDEX k_m_idx ON $DB_TABLE (k_m);"
create_index "bl_flg_idx" "CREATE INDEX bl_flg_idx ON $DB_TABLE (bl_flg);"
create_index "glon_idx" "CREATE INDEX glon_idx ON $DB_TABLE (glon);"
create_index "glat_idx" "CREATE INDEX glat_idx ON $DB_TABLE (glat);"

# Clear the database password
unset PGPASSWORD

