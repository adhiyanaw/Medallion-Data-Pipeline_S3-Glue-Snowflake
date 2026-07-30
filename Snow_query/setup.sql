show databases;
CREATE DATABASE MEDALLION_DB;
USE DATABASE MEDALLION_DB;
CREATE SCHEMA BRONZE;
CREATE SCHEMA SILVER;
CREATE SCHEMA GOLD;


CREATE OR REPLACE STORAGE INTEGRATION s3_integration
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = 'S3'
  STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::600627329594:role/snowflake_role_storage_integration'
  ENABLED = TRUE
  STORAGE_ALLOWED_LOCATIONS = ('s3://adhiyanaoregonbucket/processed/');

DESC INTEGRATION s3_integration;


CREATE OR REPLACE STAGE for_silver_stage
  URL = 's3://adhiyanaoregonbucket/processed/'
  STORAGE_INTEGRATION = s3_integration;

LIST @for_silver_stage;


CREATE OR REPLACE STAGE for_silver_stage
  URL = 's3://adhiyanaoregonbucket/processed/'
  STORAGE_INTEGRATION = s3_integration;
  -- FILE_FORMAT = (TYPE = PARQUET); -- Optional: Default format for files in this stage


CREATE OR REPLACE STAGE my_s3_stage
  URL = 's3://adhiyanaoregonbucket/'
  STORAGE_INTEGRATION = s3_integration;
  
LIST @MEDALLION_DB.BRONZE.FOR_SILVER_STAGE PATTERN='.*orders.*';    



