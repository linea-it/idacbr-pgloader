#!/bin/bash
# Database settings
DB_NAME="<dbname>"
DB_USER="user"
DB_HOST="hostname"
DB_TABLE="twomass_psc"
DB_PASSWORD="password"


# Input directory
DIR="/archive/cl/public/2mass-nifi"

# Set the database password
export PGPASSWORD=$DB_PASSWORD

# Check that the directory contains .gz files
if ls "$DIR"/*.gz 1> /dev/null 2>&1; then
    # Process each .gz file in the directory
    for file in "$DIR"/*.gz; do
        TIMESTAMP=$(date +"%Y-%m-%d %H:%M:%S")
        echo "[$TIMESTAMP] Processing $file ..."
        zcat "$file" | sed 's/| *|/|\\N|/g' | sed 's/^|/\\N|/' | sed 's/|$/|\\N/' | sed 's/\\N\\N/\\N/g' | sed 's/|/,/g' | psql -h "$DB_HOST" -U $
        if [ $? -eq 0 ]; then
            TIMESTAMP=$(date +"%Y-%m-%d %H:%M:%S")
            echo "[$TIMESTAMP] File $file processed successfully."
        else
            TIMESTAMP=$(date +"%Y-%m-%d %H:%M:%S")
            echo "[$TIMESTAMP] Error processing file $file." >&2
        fi
    done
    TIMESTAMP=$(date +"%Y-%m-%d %H:%M:%S")
    echo "[$TIMESTAMP] Processing finished."
else
    echo "No .gz file found in $DIR"
fi

# Clear the database password
unset PGPASSWORD
