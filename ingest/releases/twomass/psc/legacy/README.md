# 2MASS Data Ingestion and Indexing

This repository contains scripts for the ingestion and indexing of the Two Micron All Sky Survey (**2MASS**) data into PostgreSQL. The data pertains to the Point Source Catalog (**PSC**), which includes over 500 million stars and galaxies.

## Overview

### 2MASS

The **Two Micron All Sky Survey (2MASS)** is an astronomical survey that captured data in the near-infrared spectrum, cataloging over 500 million stars and galaxies. For more details, please refer to the [official 2MASS documentation](https://irsa.ipac.caltech.edu/Missions/2mass.html).

### Point Source Catalog (PSC)

The **Point Source Catalog (PSC)** is a comprehensive dataset within 2MASS, facilitating the efficient storage and retrieval of this vast dataset using PostgreSQL.

## Repository Contents

### Scripts

#### `import_2mass.sh`

This script handles the ingestion of 2MASS data into the `twomass.twomass_psc` table in PostgreSQL. It reads data from a CSV file and populates the database table, ensuring all necessary fields are correctly imported.

#### `index_2mass.sh`

This script creates indexes on the `twomass.twomass_psc` table to optimize query performance. The following indexes are created:

- **ra_dec_idx**: A Q3C spatial index for the `ra` and `decl` columns using `q3c_ang2ipix(ra, decl)`
- **designation_idx**: Index for the `designation` column
- **j_m_idx**: Index for the `j_m` column
- **h_m_idx**: Index for the `h_m` column
- **k_m_idx**: Index for the `k_m` column
- **bl_flg_idx**: Index for the `bl_flg` column
- **glon_idx**: Index for the `glon` column
- **glat_idx**: Index for the `glat` column

## Installation and Setup

### Prerequisites

- PostgreSQL installed
- PostGIS extension installed
- Q3C extension installed
- 2MASS data available in CSV format

### Adding Extensions

Ensure that the necessary extensions are installed in your PostgreSQL database:

```sql
CREATE EXTENSION IF NOT EXISTS postgis;
CREATE EXTENSION IF NOT EXISTS q3c;
