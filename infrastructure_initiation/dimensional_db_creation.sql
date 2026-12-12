/*
    dimensional_db_creation.sql
    Creates the empty ORDER_DDS database (idempotent).
*/
IF DB_ID('ORDER_DDS') IS NULL
BEGIN
    CREATE DATABASE ORDER_DDS;
END
GO
