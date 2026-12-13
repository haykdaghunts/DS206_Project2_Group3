/*
    staging_raw_table_creation.sql
    Static DDL for the staging raw tables (one per source sheet of raw_data_source.xlsx).
    Every table has a staging_raw_id_sk IDENTITY surrogate key and a load timestamp.
    Natural keys are intentionally NOT constrained here, so that the Pydantic
    validation step can detect (and quarantine) nulls and duplicates.
*/
USE ORDER_DDS;
GO
SET ANSI_NULLS ON;
SET QUOTED_IDENTIFIER ON;   -- required for filtered/computed-column indexes
GO

DROP TABLE IF EXISTS dbo.staging_raw_Categories;
DROP TABLE IF EXISTS dbo.staging_raw_Customers;
DROP TABLE IF EXISTS dbo.staging_raw_Employees;
DROP TABLE IF EXISTS dbo.staging_raw_OrderDetails;
DROP TABLE IF EXISTS dbo.staging_raw_Orders;
DROP TABLE IF EXISTS dbo.staging_raw_Products;
DROP TABLE IF EXISTS dbo.staging_raw_Region;
DROP TABLE IF EXISTS dbo.staging_raw_Shippers;
DROP TABLE IF EXISTS dbo.staging_raw_Suppliers;
DROP TABLE IF EXISTS dbo.staging_raw_Territories;
GO

CREATE TABLE dbo.staging_raw_Categories (
    staging_raw_id_sk   INT IDENTITY(1,1) NOT NULL PRIMARY KEY,
    loaded_at           DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    CategoryID          INT NULL,
    CategoryName        NVARCHAR(50) NULL,
    Description         NVARCHAR(MAX) NULL
);

CREATE TABLE dbo.staging_raw_Customers (
    staging_raw_id_sk   INT IDENTITY(1,1) NOT NULL PRIMARY KEY,
    loaded_at           DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    CustomerID          NVARCHAR(10) NULL,
    CompanyName         NVARCHAR(100) NULL,
    ContactName         NVARCHAR(100) NULL,
    ContactTitle        NVARCHAR(100) NULL,
    Address             NVARCHAR(200) NULL,
    City                NVARCHAR(50) NULL,
    Region              NVARCHAR(50) NULL,
    PostalCode          NVARCHAR(20) NULL,
    Country             NVARCHAR(50) NULL,
    Phone               NVARCHAR(30) NULL,
    Fax                 NVARCHAR(30) NULL
);

CREATE TABLE dbo.staging_raw_Employees (
    staging_raw_id_sk   INT IDENTITY(1,1) NOT NULL PRIMARY KEY,
    loaded_at           DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    EmployeeID          INT NULL,
    LastName            NVARCHAR(50) NULL,
    FirstName           NVARCHAR(50) NULL,
    Title               NVARCHAR(100) NULL,
    TitleOfCourtesy     NVARCHAR(30) NULL,
    BirthDate           DATETIME NULL,
    HireDate            DATETIME NULL,
    Address             NVARCHAR(200) NULL,
    City                NVARCHAR(50) NULL,
    Region              NVARCHAR(50) NULL,
    PostalCode          NVARCHAR(20) NULL,
    Country             NVARCHAR(50) NULL,
    HomePhone           NVARCHAR(30) NULL,
    Extension           NVARCHAR(10) NULL,
    Notes               NVARCHAR(MAX) NULL,
    ReportsTo           INT NULL,
    PhotoPath           NVARCHAR(255) NULL
);

CREATE TABLE dbo.staging_raw_OrderDetails (
    staging_raw_id_sk   INT IDENTITY(1,1) NOT NULL PRIMARY KEY,
    loaded_at           DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    OrderID             INT NULL,
    ProductID           INT NULL,
    UnitPrice           DECIMAL(19,4) NULL,
    Quantity            INT NULL,
    Discount            DECIMAL(5,4) NULL
);

CREATE TABLE dbo.staging_raw_Orders (
    staging_raw_id_sk   INT IDENTITY(1,1) NOT NULL PRIMARY KEY,
    loaded_at           DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    OrderID             INT NULL,
    CustomerID          NVARCHAR(10) NULL,
    EmployeeID          INT NULL,
    OrderDate           DATETIME NULL,
    RequiredDate        DATETIME NULL,
    ShippedDate         DATETIME NULL,
    ShipVia             INT NULL,
    Freight             DECIMAL(19,4) NULL,
    ShipName            NVARCHAR(100) NULL,
    ShipAddress         NVARCHAR(200) NULL,
    ShipCity            NVARCHAR(50) NULL,
    ShipRegion          NVARCHAR(50) NULL,
    ShipPostalCode      NVARCHAR(20) NULL,
    ShipCountry         NVARCHAR(50) NULL,
    TerritoryID         NVARCHAR(20) NULL
);

CREATE TABLE dbo.staging_raw_Products (
    staging_raw_id_sk   INT IDENTITY(1,1) NOT NULL PRIMARY KEY,
    loaded_at           DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    ProductID           INT NULL,
    ProductName         NVARCHAR(100) NULL,
    SupplierID          INT NULL,
    CategoryID          INT NULL,
    QuantityPerUnit     NVARCHAR(50) NULL,
    UnitPrice           DECIMAL(19,4) NULL,
    UnitsInStock        INT NULL,
    UnitsOnOrder        INT NULL,
    ReorderLevel        INT NULL,
    Discontinued        BIT NULL
);

CREATE TABLE dbo.staging_raw_Region (
    staging_raw_id_sk   INT IDENTITY(1,1) NOT NULL PRIMARY KEY,
    loaded_at           DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    RegionID            INT NULL,
    RegionDescription   NVARCHAR(50) NULL,
    RegionCategory      NVARCHAR(50) NULL,
    RegionImportance    NVARCHAR(50) NULL
);

CREATE TABLE dbo.staging_raw_Shippers (
    staging_raw_id_sk   INT IDENTITY(1,1) NOT NULL PRIMARY KEY,
    loaded_at           DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    ShipperID           INT NULL,
    CompanyName         NVARCHAR(100) NULL,
    Phone               NVARCHAR(30) NULL
);

CREATE TABLE dbo.staging_raw_Suppliers (
    staging_raw_id_sk   INT IDENTITY(1,1) NOT NULL PRIMARY KEY,
    loaded_at           DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    SupplierID          INT NULL,
    CompanyName         NVARCHAR(100) NULL,
    ContactName         NVARCHAR(100) NULL,
    ContactTitle        NVARCHAR(100) NULL,
    Address             NVARCHAR(200) NULL,
    City                NVARCHAR(50) NULL,
    Region              NVARCHAR(50) NULL,
    PostalCode          NVARCHAR(20) NULL,
    Country             NVARCHAR(50) NULL,
    Phone               NVARCHAR(30) NULL,
    Fax                 NVARCHAR(30) NULL,
    HomePage            NVARCHAR(MAX) NULL
);

CREATE TABLE dbo.staging_raw_Territories (
    staging_raw_id_sk   INT IDENTITY(1,1) NOT NULL PRIMARY KEY,
    loaded_at           DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    TerritoryID         NVARCHAR(20) NULL,
    TerritoryDescription NVARCHAR(100) NULL,
    TerritoryCode       NVARCHAR(10) NULL,
    RegionID            INT NULL
);
GO
