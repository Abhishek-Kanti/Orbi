-- Orbi PostgreSQL initialization script
-- Creates the isolated `openfga` role/database for OpenFGA and initializes
-- isolated schemas inside the primary `orbi` database per DOC-HLD-002 (Section L.1).

CREATE USER openfga WITH PASSWORD 'openfga_dev_pass';
CREATE DATABASE openfga OWNER openfga;

\connect orbi

CREATE SCHEMA IF NOT EXISTS orbi_app AUTHORIZATION orbi;
CREATE SCHEMA IF NOT EXISTS orbi_memory AUTHORIZATION orbi;
CREATE SCHEMA IF NOT EXISTS langgraph_checkpoints AUTHORIZATION orbi;
