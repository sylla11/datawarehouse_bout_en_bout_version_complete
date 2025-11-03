-- ========================
-- DATA VAULT 2.0 - SCHEMA OPTIMISE
-- ========================
-- Version: 1.0
-- Date: 2025-10-27
-- Description: Architecture Data Vault conforme aux standards avec historisation complète
-- ========================

-- ========================
-- HUBS - Entités métier
-- ========================

CREATE TABLE HUB_Customer (
    CustomerHashKey CHAR(32) PRIMARY KEY,
    CustomerId INT UNIQUE NOT NULL,
    LoadDate TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    RecordSource VARCHAR(50) NOT NULL,
    CONSTRAINT chk_customer_id CHECK (CustomerId > 0)
);

CREATE TABLE HUB_Location (
    LocationHashKey CHAR(32) PRIMARY KEY,
    LocationId INT UNIQUE NOT NULL,
    LoadDate TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    RecordSource VARCHAR(50) NOT NULL,
    CONSTRAINT chk_location_id CHECK (LocationId > 0)
);

CREATE TABLE HUB_Employee (
    EmployeeHashKey CHAR(32) PRIMARY KEY,
    EmployeeId INT UNIQUE NOT NULL,
    LoadDate TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    RecordSource VARCHAR(50) NOT NULL,
    CONSTRAINT chk_employee_id CHECK (EmployeeId > 0)
);

CREATE TABLE HUB_Invoice (
    InvoiceHashKey CHAR(32) PRIMARY KEY,
    InvoiceId INT UNIQUE NOT NULL,
    LoadDate TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    RecordSource VARCHAR(50) NOT NULL,
    CONSTRAINT chk_invoice_id CHECK (InvoiceId > 0)
);

CREATE TABLE HUB_InvoiceLine (
    InvoiceLineHashKey CHAR(32) PRIMARY KEY,
    InvoiceLineId INT UNIQUE NOT NULL,
    LoadDate TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    RecordSource VARCHAR(50) NOT NULL,
    CONSTRAINT chk_invoiceline_id CHECK (InvoiceLineId > 0)
);

CREATE TABLE HUB_Track (
    TrackHashKey CHAR(32) PRIMARY KEY,
    TrackId INT UNIQUE NOT NULL,
    LoadDate TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    RecordSource VARCHAR(50) NOT NULL,
    CONSTRAINT chk_track_id CHECK (TrackId > 0)
);

CREATE TABLE HUB_Title (
    TitleHashKey CHAR(32) PRIMARY KEY,
    TitleId INT UNIQUE NOT NULL,
    LoadDate TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    RecordSource VARCHAR(50) NOT NULL,
    CONSTRAINT chk_title_id CHECK (TitleId > 0)
);

-- ========================
-- LINKS - Relations entre entités
-- ========================

CREATE TABLE LINK_CustomerLocation (
    CustomerLocationHashKey CHAR(32) PRIMARY KEY,
    CustomerHashKey CHAR(32) NOT NULL REFERENCES HUB_Customer(CustomerHashKey),
    LocationHashKey CHAR(32) NOT NULL REFERENCES HUB_Location(LocationHashKey),
    LoadDate TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    RecordSource VARCHAR(50) NOT NULL,
    UNIQUE(CustomerHashKey, LocationHashKey)
);

CREATE TABLE LINK_CustomerInvoice (
    CustomerInvoiceHashKey CHAR(32) PRIMARY KEY,
    CustomerHashKey CHAR(32) NOT NULL REFERENCES HUB_Customer(CustomerHashKey),
    InvoiceHashKey CHAR(32) NOT NULL REFERENCES HUB_Invoice(InvoiceHashKey),
    LoadDate TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    RecordSource VARCHAR(50) NOT NULL,
    UNIQUE(CustomerHashKey, InvoiceHashKey)
);

CREATE TABLE LINK_EmployeeCustomer (
    EmployeeCustomerHashKey CHAR(32) PRIMARY KEY,
    EmployeeHashKey CHAR(32) NOT NULL REFERENCES HUB_Employee(EmployeeHashKey),
    CustomerHashKey CHAR(32) NOT NULL REFERENCES HUB_Customer(CustomerHashKey),
    LoadDate TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    RecordSource VARCHAR(50) NOT NULL,
    UNIQUE(EmployeeHashKey, CustomerHashKey)
);

CREATE TABLE LINK_EmployeeInvoice (
    EmployeeInvoiceHashKey CHAR(32) PRIMARY KEY,
    EmployeeHashKey CHAR(32) NOT NULL REFERENCES HUB_Employee(EmployeeHashKey),
    InvoiceHashKey CHAR(32) NOT NULL REFERENCES HUB_Invoice(InvoiceHashKey),
    LoadDate TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    RecordSource VARCHAR(50) NOT NULL,
    UNIQUE(EmployeeHashKey, InvoiceHashKey)
);

CREATE TABLE LINK_EmployeeLocation (
    EmployeeLocationHashKey CHAR(32) PRIMARY KEY,
    EmployeeHashKey CHAR(32) NOT NULL REFERENCES HUB_Employee(EmployeeHashKey),
    LocationHashKey CHAR(32) NOT NULL REFERENCES HUB_Location(LocationHashKey),
    LoadDate TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    RecordSource VARCHAR(50) NOT NULL,
    UNIQUE(EmployeeHashKey, LocationHashKey)
);

CREATE TABLE LINK_EmployeeTitle (
    EmployeeTitleHashKey CHAR(32) PRIMARY KEY,
    EmployeeHashKey CHAR(32) NOT NULL REFERENCES HUB_Employee(EmployeeHashKey),
    TitleHashKey CHAR(32) NOT NULL REFERENCES HUB_Title(TitleHashKey),
    LoadDate TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    RecordSource VARCHAR(50) NOT NULL,
    UNIQUE(EmployeeHashKey, TitleHashKey, LoadDate)
);

CREATE TABLE LINK_EmployeeManager (
    EmployeeManagerHashKey CHAR(32) PRIMARY KEY,
    EmployeeHashKey CHAR(32) NOT NULL REFERENCES HUB_Employee(EmployeeHashKey),
    ManagerHashKey CHAR(32) NOT NULL REFERENCES HUB_Employee(EmployeeHashKey),
    LoadDate TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    RecordSource VARCHAR(50) NOT NULL,
    UNIQUE(EmployeeHashKey, ManagerHashKey, LoadDate)
);

CREATE TABLE LINK_InvoiceInvoiceLine (
    InvoiceInvoiceLineHashKey CHAR(32) PRIMARY KEY,
    InvoiceHashKey CHAR(32) NOT NULL REFERENCES HUB_Invoice(InvoiceHashKey),
    InvoiceLineHashKey CHAR(32) NOT NULL REFERENCES HUB_InvoiceLine(InvoiceLineHashKey),
    LoadDate TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    RecordSource VARCHAR(50) NOT NULL,
    UNIQUE(InvoiceHashKey, InvoiceLineHashKey)
);

CREATE TABLE LINK_InvoiceLineTrack (
    InvoiceLineTrackHashKey CHAR(32) PRIMARY KEY,
    InvoiceLineHashKey CHAR(32) NOT NULL REFERENCES HUB_InvoiceLine(InvoiceLineHashKey),
    TrackHashKey CHAR(32) NOT NULL REFERENCES HUB_Track(TrackHashKey),
    LoadDate TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    RecordSource VARCHAR(50) NOT NULL,
    UNIQUE(InvoiceLineHashKey, TrackHashKey)
);

-- ========================
-- SATELLITES - Attributs descriptifs avec historisation
-- ========================

CREATE TABLE SAT_Customer (
    CustomerHashKey CHAR(32) NOT NULL REFERENCES HUB_Customer(CustomerHashKey),
    LoadDate TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    LoadEndDate TIMESTAMP,
    RecordSource VARCHAR(50) NOT NULL,
    HashDiff CHAR(32) NOT NULL,
    CustomerFirstName VARCHAR(255),
    CustomerLastName VARCHAR(255) NOT NULL,
    CustomerPhone VARCHAR(50),
    CustomerEmail VARCHAR(255) NOT NULL,
    IsActive BOOLEAN DEFAULT TRUE,
    PRIMARY KEY (CustomerHashKey, LoadDate),
    CONSTRAINT chk_customer_email CHECK (CustomerEmail LIKE '%@%'),
    CONSTRAINT chk_load_dates CHECK (LoadEndDate IS NULL OR LoadEndDate > LoadDate)
);

CREATE TABLE SAT_CustomerLocation (
    LocationHashKey CHAR(32) NOT NULL REFERENCES HUB_Location(LocationHashKey),
    LoadDate TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    LoadEndDate TIMESTAMP,
    RecordSource VARCHAR(50) NOT NULL,
    HashDiff CHAR(32) NOT NULL,
    CustomerAddress VARCHAR(255) NOT NULL,
    CustomerCity VARCHAR(255) NOT NULL,
    CustomerState VARCHAR(255),
    CustomerCountry VARCHAR(255) NOT NULL,
    CustomerPostalCode VARCHAR(50),
    IsActive BOOLEAN DEFAULT TRUE,
    PRIMARY KEY (LocationHashKey, LoadDate),
    CONSTRAINT chk_cust_loc_dates CHECK (LoadEndDate IS NULL OR LoadEndDate > LoadDate)
);

CREATE TABLE SAT_BillingLocation (
    LocationHashKey CHAR(32) NOT NULL REFERENCES HUB_Location(LocationHashKey),
    LoadDate TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    LoadEndDate TIMESTAMP,
    RecordSource VARCHAR(50) NOT NULL,
    HashDiff CHAR(32) NOT NULL,
    BillingAddress VARCHAR(255) NOT NULL,
    BillingCity VARCHAR(255) NOT NULL,
    BillingState VARCHAR(255),
    BillingCountry VARCHAR(255) NOT NULL,
    BillingPostalCode VARCHAR(50),
    IsActive BOOLEAN DEFAULT TRUE,
    PRIMARY KEY (LocationHashKey, LoadDate),
    CONSTRAINT chk_bill_loc_dates CHECK (LoadEndDate IS NULL OR LoadEndDate > LoadDate)
);

CREATE TABLE SAT_EmployeeLocation (
    LocationHashKey CHAR(32) NOT NULL REFERENCES HUB_Location(LocationHashKey),
    LoadDate TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    LoadEndDate TIMESTAMP,
    RecordSource VARCHAR(50) NOT NULL,
    HashDiff CHAR(32) NOT NULL,
    EmployeeAddress VARCHAR(255) NOT NULL,
    EmployeeCity VARCHAR(255) NOT NULL,
    EmployeeState VARCHAR(255),
    EmployeeCountry VARCHAR(255) NOT NULL,
    EmployeePostalCode VARCHAR(50),
    IsActive BOOLEAN DEFAULT TRUE,
    PRIMARY KEY (LocationHashKey, LoadDate),
    CONSTRAINT chk_emp_loc_dates CHECK (LoadEndDate IS NULL OR LoadEndDate > LoadDate)
);

CREATE TABLE SAT_Employee (
    EmployeeHashKey CHAR(32) NOT NULL REFERENCES HUB_Employee(EmployeeHashKey),
    LoadDate TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    LoadEndDate TIMESTAMP,
    RecordSource VARCHAR(50) NOT NULL,
    HashDiff CHAR(32) NOT NULL,
    EmployeeFirstName VARCHAR(255) NOT NULL,
    EmployeeLastName VARCHAR(255) NOT NULL,
    EmployeeBirthDate DATE,
    EmployeeHireDate DATE NOT NULL,
    EmployeePhone VARCHAR(50),
    EmployeeEmail VARCHAR(255) NOT NULL,
    IsActive BOOLEAN DEFAULT TRUE,
    PRIMARY KEY (EmployeeHashKey, LoadDate),
    CONSTRAINT chk_employee_email CHECK (EmployeeEmail LIKE '%@%'),
    CONSTRAINT chk_employee_dates CHECK (LoadEndDate IS NULL OR LoadEndDate > LoadDate),
    CONSTRAINT chk_hire_birth CHECK (EmployeeHireDate > EmployeeBirthDate)
);

CREATE TABLE SAT_EmployeeTitle (
    EmployeeTitleHashKey CHAR(32) NOT NULL REFERENCES LINK_EmployeeTitle(EmployeeTitleHashKey),
    LoadDate TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    LoadEndDate TIMESTAMP,
    RecordSource VARCHAR(50) NOT NULL,
    HashDiff CHAR(32) NOT NULL,
    AppointmentDate DATE NOT NULL,
    EffectiveStartDate DATE,
    EffectiveEndDate DATE,
    IsActive BOOLEAN DEFAULT TRUE,
    PRIMARY KEY (EmployeeTitleHashKey, LoadDate),
    CONSTRAINT chk_emp_title_dates CHECK (LoadEndDate IS NULL OR LoadEndDate > LoadDate),
    CONSTRAINT chk_effective_dates CHECK (EffectiveEndDate IS NULL OR EffectiveEndDate > EffectiveStartDate)
);

CREATE TABLE SAT_Invoice (
    InvoiceHashKey CHAR(32) NOT NULL REFERENCES HUB_Invoice(InvoiceHashKey),
    LoadDate TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    LoadEndDate TIMESTAMP,
    RecordSource VARCHAR(50) NOT NULL,
    HashDiff CHAR(32) NOT NULL,
    InvoiceDate TIMESTAMP NOT NULL,
    InvoiceTotal NUMERIC(10,2),
    TaxAmount NUMERIC(10,2),
    IsActive BOOLEAN DEFAULT TRUE,
    PRIMARY KEY (InvoiceHashKey, LoadDate),
    CONSTRAINT chk_invoice_dates CHECK (LoadEndDate IS NULL OR LoadEndDate > LoadDate),
    CONSTRAINT chk_invoice_amounts CHECK (InvoiceTotal >= 0 AND TaxAmount >= 0)
);

CREATE TABLE SAT_InvoiceLine (
    InvoiceLineHashKey CHAR(32) NOT NULL REFERENCES HUB_InvoiceLine(InvoiceLineHashKey),
    LoadDate TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    LoadEndDate TIMESTAMP,
    RecordSource VARCHAR(50) NOT NULL,
    HashDiff CHAR(32) NOT NULL,
    Quantity INT NOT NULL,
    UnitPrice NUMERIC(10,2) NOT NULL,
    LineTotal NUMERIC(10,2),
    IsActive BOOLEAN DEFAULT TRUE,
    PRIMARY KEY (InvoiceLineHashKey, LoadDate),
    CONSTRAINT chk_invoiceline_dates CHECK (LoadEndDate IS NULL OR LoadEndDate > LoadDate),
    CONSTRAINT chk_quantity CHECK (Quantity > 0),
    CONSTRAINT chk_unit_price CHECK (UnitPrice >= 0)
);

CREATE TABLE SAT_Track (
    TrackHashKey CHAR(32) NOT NULL REFERENCES HUB_Track(TrackHashKey),
    LoadDate TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    LoadEndDate TIMESTAMP,
    RecordSource VARCHAR(50) NOT NULL,
    HashDiff CHAR(32) NOT NULL,
    TrackName VARCHAR(500) NOT NULL,
    TrackComposer VARCHAR(500),
    TrackDuration INT,
    UnitPrice NUMERIC(10,2) NOT NULL,
    IsActive BOOLEAN DEFAULT TRUE,
    PRIMARY KEY (TrackHashKey, LoadDate),
    CONSTRAINT chk_track_dates CHECK (LoadEndDate IS NULL OR LoadEndDate > LoadDate),
    CONSTRAINT chk_track_price CHECK (UnitPrice >= 0),
    CONSTRAINT chk_track_duration CHECK (TrackDuration IS NULL OR TrackDuration > 0)
);

CREATE TABLE SAT_Title (
    TitleHashKey CHAR(32) NOT NULL REFERENCES HUB_Title(TitleHashKey),
    LoadDate TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    LoadEndDate TIMESTAMP,
    RecordSource VARCHAR(50) NOT NULL,
    HashDiff CHAR(32) NOT NULL,
    TitleName VARCHAR(255) NOT NULL,
    TitleDescription TEXT,
    TitleLevel VARCHAR(50),
    SalaryGrade VARCHAR(50),
    IsActive BOOLEAN DEFAULT TRUE,
    PRIMARY KEY (TitleHashKey, LoadDate),
    CONSTRAINT chk_title_dates CHECK (LoadEndDate IS NULL OR LoadEndDate > LoadDate)
);

-- ========================
-- INDEX - Optimisation des performances
-- ========================

-- Index sur les clés étrangères des LINKS
CREATE INDEX idx_custloc_customer ON LINK_CustomerLocation(CustomerHashKey);
CREATE INDEX idx_custloc_location ON LINK_CustomerLocation(LocationHashKey);
CREATE INDEX idx_custinv_customer ON LINK_CustomerInvoice(CustomerHashKey);
CREATE INDEX idx_custinv_invoice ON LINK_CustomerInvoice(InvoiceHashKey);
CREATE INDEX idx_empcust_employee ON LINK_EmployeeCustomer(EmployeeHashKey);
CREATE INDEX idx_empcust_customer ON LINK_EmployeeCustomer(CustomerHashKey);
CREATE INDEX idx_empinv_employee ON LINK_EmployeeInvoice(EmployeeHashKey);
CREATE INDEX idx_empinv_invoice ON LINK_EmployeeInvoice(InvoiceHashKey);
CREATE INDEX idx_emploc_employee ON LINK_EmployeeLocation(EmployeeHashKey);
CREATE INDEX idx_emploc_location ON LINK_EmployeeLocation(LocationHashKey);
CREATE INDEX idx_emptitle_employee ON LINK_EmployeeTitle(EmployeeHashKey);
CREATE INDEX idx_emptitle_title ON LINK_EmployeeTitle(TitleHashKey);
CREATE INDEX idx_empmgr_employee ON LINK_EmployeeManager(EmployeeHashKey);
CREATE INDEX idx_empmgr_manager ON LINK_EmployeeManager(ManagerHashKey);
CREATE INDEX idx_invline_invoice ON LINK_InvoiceInvoiceLine(InvoiceHashKey);
CREATE INDEX idx_invline_line ON LINK_InvoiceInvoiceLine(InvoiceLineHashKey);
CREATE INDEX idx_linetrack_line ON LINK_InvoiceLineTrack(InvoiceLineHashKey);
CREATE INDEX idx_linetrack_track ON LINK_InvoiceLineTrack(TrackHashKey);

-- Index sur les satellites pour les requêtes temporelles
CREATE INDEX idx_sat_customer_active ON SAT_Customer(CustomerHashKey, IsActive) WHERE IsActive = TRUE;
CREATE INDEX idx_sat_customer_dates ON SAT_Customer(LoadDate, LoadEndDate);
CREATE INDEX idx_sat_custloc_active ON SAT_CustomerLocation(LocationHashKey, IsActive) WHERE IsActive = TRUE;
CREATE INDEX idx_sat_billloc_active ON SAT_BillingLocation(LocationHashKey, IsActive) WHERE IsActive = TRUE;
CREATE INDEX idx_sat_emploc_active ON SAT_EmployeeLocation(LocationHashKey, IsActive) WHERE IsActive = TRUE;
CREATE INDEX idx_sat_employee_active ON SAT_Employee(EmployeeHashKey, IsActive) WHERE IsActive = TRUE;
CREATE INDEX idx_sat_employee_dates ON SAT_Employee(LoadDate, LoadEndDate);
CREATE INDEX idx_sat_emptitle_active ON SAT_EmployeeTitle(EmployeeTitleHashKey, IsActive) WHERE IsActive = TRUE;
CREATE INDEX idx_sat_invoice_active ON SAT_Invoice(InvoiceHashKey, IsActive) WHERE IsActive = TRUE;
CREATE INDEX idx_sat_invoice_date ON SAT_Invoice(InvoiceDate);
CREATE INDEX idx_sat_invline_active ON SAT_InvoiceLine(InvoiceLineHashKey, IsActive) WHERE IsActive = TRUE;
CREATE INDEX idx_sat_track_active ON SAT_Track(TrackHashKey, IsActive) WHERE IsActive = TRUE;
CREATE INDEX idx_sat_title_active ON SAT_Title(TitleHashKey, IsActive) WHERE IsActive = TRUE;

-- Index sur les business keys des HUBs
CREATE INDEX idx_hub_customer_bk ON HUB_Customer(CustomerId);
CREATE INDEX idx_hub_location_bk ON HUB_Location(LocationId);
CREATE INDEX idx_hub_employee_bk ON HUB_Employee(EmployeeId);
CREATE INDEX idx_hub_invoice_bk ON HUB_Invoice(InvoiceId);
CREATE INDEX idx_hub_invoiceline_bk ON HUB_InvoiceLine(InvoiceLineId);
CREATE INDEX idx_hub_track_bk ON HUB_Track(TrackId);
CREATE INDEX idx_hub_title_bk ON HUB_Title(TitleId);

-- ========================
-- VUES - Accès simplifié aux données actuelles
-- ========================

CREATE VIEW VW_Customer_Current AS
SELECT 
    h.CustomerHashKey,
    h.CustomerId,
    s.CustomerFirstName,
    s.CustomerLastName,
    s.CustomerPhone,
    s.CustomerEmail,
    s.LoadDate AS EffectiveDate
FROM HUB_Customer h
INNER JOIN SAT_Customer s ON h.CustomerHashKey = s.CustomerHashKey
WHERE s.IsActive = TRUE;

CREATE VIEW VW_Employee_Current AS
SELECT 
    h.EmployeeHashKey,
    h.EmployeeId,
    s.EmployeeFirstName,
    s.EmployeeLastName,
    s.EmployeeBirthDate,
    s.EmployeeHireDate,
    s.EmployeePhone,
    s.EmployeeEmail,
    s.LoadDate AS EffectiveDate
FROM HUB_Employee h
INNER JOIN SAT_Employee s ON h.EmployeeHashKey = s.EmployeeHashKey
WHERE s.IsActive = TRUE;

CREATE VIEW VW_Invoice_Current AS
SELECT 
    h.InvoiceHashKey,
    h.InvoiceId,
    s.InvoiceDate,
    s.InvoiceTotal,
    s.TaxAmount,
    s.LoadDate AS EffectiveDate
FROM HUB_Invoice h
INNER JOIN SAT_Invoice s ON h.InvoiceHashKey = s.InvoiceHashKey
WHERE s.IsActive = TRUE;

CREATE VIEW VW_Track_Current AS
SELECT 
    h.TrackHashKey,
    h.TrackId,
    s.TrackName,
    s.TrackComposer,
    s.TrackDuration,
    s.UnitPrice,
    s.LoadDate AS EffectiveDate
FROM HUB_Track h
INNER JOIN SAT_Track s ON h.TrackHashKey = s.TrackHashKey
WHERE s.IsActive = TRUE;

-- ========================
-- COMMENTAIRES
-- ========================

COMMENT ON SCHEMA public IS 'Data Vault 2.0 - Architecture optimisée avec historisation complète';

COMMENT ON TABLE HUB_Customer IS 'Hub contenant les clés métier uniques des clients';
COMMENT ON TABLE SAT_Customer IS 'Satellite historisant les attributs descriptifs des clients';
COMMENT ON TABLE LINK_CustomerInvoice IS 'Link associant les clients aux factures';

COMMENT ON COLUMN SAT_Customer.HashDiff IS 'Hash MD5 des attributs pour détecter les changements';
COMMENT ON COLUMN SAT_Customer.LoadEndDate IS 'Date de fin de validité (NULL = enregistrement actif)';
COMMENT ON COLUMN SAT_Customer.IsActive IS 'Flag indiquant si l''enregistrement est actif (optimisation requêtes)';