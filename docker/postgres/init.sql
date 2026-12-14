-- One Postgres instance: Airflow metadata, the analytics warehouse, and Metabase's app DB.
-- CREATEDB lets the warehouse integration tests create a throwaway database.
CREATE USER rackwatch WITH PASSWORD 'rackwatch' CREATEDB;
CREATE DATABASE warehouse OWNER rackwatch;
CREATE USER metabase WITH PASSWORD 'metabase';
CREATE DATABASE metabase OWNER metabase;
-- Read-only role used by the BI tool: operations users explore the marts, they cannot write.
CREATE USER bi_reader WITH PASSWORD 'bi_reader';
