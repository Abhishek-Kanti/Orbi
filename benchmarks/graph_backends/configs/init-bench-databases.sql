-- Isolated benchmark PostgreSQL initialization script (mirrors infra/postgres/init-databases.sql).
CREATE USER openfga WITH PASSWORD 'openfga_dev_pass';
CREATE DATABASE openfga OWNER openfga;

\connect orbi

CREATE SCHEMA IF NOT EXISTS orbi_app AUTHORIZATION orbi;
CREATE SCHEMA IF NOT EXISTS orbi_memory AUTHORIZATION orbi;
CREATE SCHEMA IF NOT EXISTS langgraph_checkpoints AUTHORIZATION orbi;
