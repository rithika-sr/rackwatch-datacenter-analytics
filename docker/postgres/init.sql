-- One Postgres instance: Airflow metadata, the analytics warehouse, and Metabase's app DB.
CREATE USER rackwatch WITH PASSWORD 'rackwatch';
CREATE DATABASE warehouse OWNER rackwatch;
CREATE USER metabase WITH PASSWORD 'metabase';
CREATE DATABASE metabase OWNER metabase;
-- Read-only role used by the BI tool: operations users explore the marts, they cannot write.
CREATE USER bi_reader WITH PASSWORD 'bi_reader';
