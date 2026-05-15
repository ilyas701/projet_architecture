-- ============================================
-- Initialize All Databases
-- ============================================

-- Create databases
CREATE DATABASE airflow_db;
CREATE DATABASE superset_db;

-- Connect to news_dw (the default news_dw database is already created)
-- All schema tables will be created in news_dw via schema.sql
