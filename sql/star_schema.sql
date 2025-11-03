-- ========================================================================================
-- DATAMART - SCHÉMA EN ÉTOILE (STAR SCHEMA) - VERSION CORRIGÉE
-- ========================================================================================
-- Version: 2.0
-- Date: 2025-10-31
-- Description: Modèle dimensionnel optimisé pour l'analyse BI
--              Alimenté depuis le Data Vault 2.0
--              Période des données: 2009-01-01 → 2013-12-22
-- Corrections: 
--   - dim_employee: Suppression de years_of_service (colonne calculée non-immutable)
--   - dim_location: Correction de la contrainte UNIQUE avec COALESCE
-- ========================================================================================

\echo '================================================================================'
\echo '🌟 CRÉATION DU SCHÉMA EN ÉTOILE - DATAMART (VERSION CORRIGÉE)'
\echo '================================================================================'

-- ========================================================================================
-- 1. CRÉATION DU SCHÉMA DATAMART
-- ========================================================================================

DROP SCHEMA IF EXISTS datamart CASCADE;
CREATE SCHEMA datamart;

COMMENT ON SCHEMA datamart IS 'Schéma en étoile (Star Schema) pour analyse BI - Alimenté depuis Data Vault 2.0';

\echo '✅ Schéma datamart créé'

-- ========================================================================================
-- 2. DIMENSIONS - Slowly Changing Dimensions (SCD Type 2)
-- ========================================================================================

-- ----------------------------------------------------------------------------------------
-- DIM_DATE - Dimension calendrier (2009-2014)
-- ----------------------------------------------------------------------------------------
\echo '📅 Création dim_date...'

CREATE TABLE datamart.dim_date (
    date_key INT PRIMARY KEY,
    date_actual DATE NOT NULL UNIQUE,
    
    -- Jour
    day_of_week INT NOT NULL CHECK (day_of_week BETWEEN 0 AND 6),
    day_name VARCHAR(10) NOT NULL,
    day_name_short VARCHAR(3) NOT NULL,
    day_of_month INT NOT NULL CHECK (day_of_month BETWEEN 1 AND 31),
    day_of_year INT NOT NULL CHECK (day_of_year BETWEEN 1 AND 366),
    
    -- Semaine
    week_of_year INT NOT NULL CHECK (week_of_year BETWEEN 1 AND 53),
    week_of_month INT NOT NULL,
    
    -- Mois
    month_number INT NOT NULL CHECK (month_number BETWEEN 1 AND 12),
    month_name VARCHAR(20) NOT NULL,
    month_name_short VARCHAR(3) NOT NULL,
    
    -- Trimestre
    quarter INT NOT NULL CHECK (quarter BETWEEN 1 AND 4),
    quarter_name VARCHAR(2) NOT NULL,
    
    -- Année
    year INT NOT NULL CHECK (year >= 2009 AND year <= 2014),
    
    -- Indicateurs
    is_weekend BOOLEAN NOT NULL,
    is_holiday BOOLEAN DEFAULT FALSE,
    is_business_day BOOLEAN NOT NULL,
    
    -- Année fiscale (commence en avril)
    fiscal_year INT NOT NULL,
    fiscal_quarter INT NOT NULL CHECK (fiscal_quarter BETWEEN 1 AND 4),
    fiscal_month INT NOT NULL CHECK (fiscal_month BETWEEN 1 AND 12)
);

CREATE INDEX idx_dim_date_year ON datamart.dim_date(year);
CREATE INDEX idx_dim_date_month ON datamart.dim_date(year, month_number);
CREATE INDEX idx_dim_date_quarter ON datamart.dim_date(year, quarter);

COMMENT ON TABLE datamart.dim_date IS 'Dimension calendrier 2009-2014 pour analyse temporelle';

-- ----------------------------------------------------------------------------------------
-- DIM_CUSTOMER - Dimension clients (SCD Type 2)
-- ----------------------------------------------------------------------------------------
\echo '👥 Création dim_customer...'

CREATE TABLE datamart.dim_customer (
    customer_key SERIAL PRIMARY KEY,
    customer_id INT NOT NULL,
    customer_hash_key CHAR(32) NOT NULL,
    
    -- Informations personnelles
    first_name VARCHAR(255),
    last_name VARCHAR(255) NOT NULL,
    full_name VARCHAR(511) GENERATED ALWAYS AS (
        COALESCE(first_name || ' ', '') || last_name
    ) STORED,
    company VARCHAR(255),
    email VARCHAR(255) NOT NULL,
    phone VARCHAR(50),
    
    -- Adresse client
    address VARCHAR(255),
    city VARCHAR(255),
    state VARCHAR(255),
    country VARCHAR(255) NOT NULL,
    postal_code VARCHAR(50),
    
    -- Région géographique
    region VARCHAR(50),
    continent VARCHAR(50),
    
    -- Support
    support_rep_id INT,
    support_rep_name VARCHAR(255),
    
    -- Attributs calculés
    customer_since DATE,
    customer_segment VARCHAR(50),
    
    -- Gestion SCD Type 2
    effective_date TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    expiration_date TIMESTAMP,
    is_current BOOLEAN NOT NULL DEFAULT TRUE,
    
    -- Métadonnées
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    
    CONSTRAINT chk_customer_scd_dates CHECK (expiration_date IS NULL OR expiration_date > effective_date)
);

CREATE INDEX idx_dim_customer_id ON datamart.dim_customer(customer_id);
CREATE INDEX idx_dim_customer_current ON datamart.dim_customer(customer_id, is_current) WHERE is_current = TRUE;
CREATE INDEX idx_dim_customer_country ON datamart.dim_customer(country);
CREATE INDEX idx_dim_customer_city ON datamart.dim_customer(city);
CREATE INDEX idx_dim_customer_segment ON datamart.dim_customer(customer_segment);

COMMENT ON TABLE datamart.dim_customer IS 'Dimension clients avec historisation SCD Type 2';
COMMENT ON COLUMN datamart.dim_customer.customer_segment IS 'Segment: VIP, Régulier, Occasionnel, Nouveau';

-- ----------------------------------------------------------------------------------------
-- DIM_EMPLOYEE - Dimension employés (SCD Type 2) - CORRIGÉ
-- ----------------------------------------------------------------------------------------
\echo '👨‍💼 Création dim_employee...'

CREATE TABLE datamart.dim_employee (
    employee_key SERIAL PRIMARY KEY,
    employee_id INT NOT NULL,
    employee_hash_key CHAR(32) NOT NULL,
    
    -- Informations personnelles
    first_name VARCHAR(255) NOT NULL,
    last_name VARCHAR(255) NOT NULL,
    full_name VARCHAR(511) GENERATED ALWAYS AS (first_name || ' ' || last_name) STORED,
    email VARCHAR(255) NOT NULL,
    phone VARCHAR(50),
    fax VARCHAR(50),
    
    -- Informations professionnelles
    title VARCHAR(255),
    hire_date DATE,
    birth_date DATE,
    -- Note: years_of_service supprimé (calculé à la volée dans les requêtes)
    
    -- Adresse employé
    address VARCHAR(255),
    city VARCHAR(255),
    state VARCHAR(255),
    country VARCHAR(255),
    postal_code VARCHAR(50),
    
    -- Hiérarchie
    reports_to_id INT,
    manager_name VARCHAR(255),
    
    -- Gestion SCD Type 2
    effective_date TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    expiration_date TIMESTAMP,
    is_current BOOLEAN NOT NULL DEFAULT TRUE,
    
    -- Métadonnées
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    
    CONSTRAINT chk_employee_scd_dates CHECK (expiration_date IS NULL OR expiration_date > effective_date)
);

CREATE INDEX idx_dim_employee_id ON datamart.dim_employee(employee_id);
CREATE INDEX idx_dim_employee_current ON datamart.dim_employee(employee_id, is_current) WHERE is_current = TRUE;
CREATE INDEX idx_dim_employee_title ON datamart.dim_employee(title);
CREATE INDEX idx_dim_employee_manager ON datamart.dim_employee(reports_to_id);

COMMENT ON TABLE datamart.dim_employee IS 'Dimension employés avec historisation SCD Type 2';

-- ----------------------------------------------------------------------------------------
-- DIM_TRACK - Dimension pistes musicales (SCD Type 2)
-- ----------------------------------------------------------------------------------------
\echo '🎵 Création dim_track...'

CREATE TABLE datamart.dim_track (
    track_key SERIAL PRIMARY KEY,
    track_id INT NOT NULL,
    track_hash_key CHAR(32) NOT NULL,
    
    -- Informations du track
    track_name VARCHAR(500) NOT NULL,
    composer VARCHAR(500),
    duration_ms INT,
    duration_formatted VARCHAR(10) GENERATED ALWAYS AS (
        CASE 
            WHEN duration_ms IS NOT NULL THEN
                LPAD((duration_ms / 60000)::TEXT, 2, '0') || ':' || 
                LPAD(((duration_ms % 60000) / 1000)::TEXT, 2, '0')
            ELSE NULL
        END
    ) STORED,
    unit_price NUMERIC(10,2) NOT NULL,
    
    -- Catégorisation
    price_category VARCHAR(20) GENERATED ALWAYS AS (
        CASE 
            WHEN unit_price < 0.99 THEN 'Budget'
            WHEN unit_price = 0.99 THEN 'Standard'
            WHEN unit_price > 0.99 AND unit_price <= 1.99 THEN 'Premium'
            ELSE 'Deluxe'
        END
    ) STORED,
    
    -- Gestion SCD Type 2
    effective_date TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    expiration_date TIMESTAMP,
    is_current BOOLEAN NOT NULL DEFAULT TRUE,
    
    -- Métadonnées
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    
    CONSTRAINT chk_track_scd_dates CHECK (expiration_date IS NULL OR expiration_date > effective_date),
    CONSTRAINT chk_track_price CHECK (unit_price >= 0)
);

CREATE INDEX idx_dim_track_id ON datamart.dim_track(track_id);
CREATE INDEX idx_dim_track_current ON datamart.dim_track(track_id, is_current) WHERE is_current = TRUE;
CREATE INDEX idx_dim_track_name ON datamart.dim_track(track_name);
CREATE INDEX idx_dim_track_price ON datamart.dim_track(price_category);

COMMENT ON TABLE datamart.dim_track IS 'Dimension pistes musicales avec historisation SCD Type 2';

-- ----------------------------------------------------------------------------------------
-- DIM_LOCATION - Dimension localisations géographiques - CORRIGÉ
-- ----------------------------------------------------------------------------------------
\echo '🌍 Création dim_location...'

CREATE TABLE datamart.dim_location (
    location_key SERIAL PRIMARY KEY,
    
    -- Adresse
    address VARCHAR(255),
    city VARCHAR(255) NOT NULL,
    state VARCHAR(255),
    country VARCHAR(255) NOT NULL,
    postal_code VARCHAR(50),
    
    -- Agrégations géographiques
    region VARCHAR(100),
    continent VARCHAR(50),
    
    -- Métadonnées
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- Index unique pour gérer les doublons
CREATE UNIQUE INDEX uq_location_full ON datamart.dim_location(
    city, 
    COALESCE(state, ''), 
    country, 
    COALESCE(postal_code, '')
);

CREATE INDEX idx_dim_location_country ON datamart.dim_location(country);
CREATE INDEX idx_dim_location_city ON datamart.dim_location(city);
CREATE INDEX idx_dim_location_region ON datamart.dim_location(region);

COMMENT ON TABLE datamart.dim_location IS 'Dimension localisations géographiques de facturation';

-- ========================================================================================
-- 3. TABLES DE FAITS
-- ========================================================================================

-- ----------------------------------------------------------------------------------------
-- FACT_SALES - Table de faits des ventes (niveau facture agrégé)
-- ----------------------------------------------------------------------------------------
\echo '📊 Création fact_sales...'

CREATE TABLE datamart.fact_sales (
    sales_key SERIAL PRIMARY KEY,
    
    -- Clés de dimensions (Foreign Keys)
    date_key INT NOT NULL REFERENCES datamart.dim_date(date_key),
    customer_key INT NOT NULL REFERENCES datamart.dim_customer(customer_key),
    employee_key INT NOT NULL REFERENCES datamart.dim_employee(employee_key),
    billing_location_key INT REFERENCES datamart.dim_location(location_key),
    
    -- Dimensions dégénérées (degenerate dimensions)
    invoice_id INT NOT NULL UNIQUE,
    invoice_hash_key CHAR(32) NOT NULL,
    
    -- Mesures additives (montants)
    total_amount NUMERIC(12,2) NOT NULL DEFAULT 0,
    tax_amount NUMERIC(12,2) NOT NULL DEFAULT 0,
    net_amount NUMERIC(12,2) GENERATED ALWAYS AS (total_amount - tax_amount) STORED,
    
    -- Mesures semi-additives (compteurs)
    line_count INT NOT NULL DEFAULT 0,
    track_count INT NOT NULL DEFAULT 0,
    
    -- Mesures dérivées
    average_line_amount NUMERIC(12,2),
    average_track_price NUMERIC(10,2),
    
    -- Timestamps
    invoice_date TIMESTAMP NOT NULL,
    
    -- Métadonnées
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    
    CONSTRAINT chk_sales_amounts CHECK (total_amount >= 0 AND tax_amount >= 0),
    CONSTRAINT chk_sales_counts CHECK (line_count > 0 AND track_count > 0)
);

-- Index pour optimiser les requêtes BI
CREATE INDEX idx_fact_sales_date ON datamart.fact_sales(date_key);
CREATE INDEX idx_fact_sales_customer ON datamart.fact_sales(customer_key);
CREATE INDEX idx_fact_sales_employee ON datamart.fact_sales(employee_key);
CREATE INDEX idx_fact_sales_location ON datamart.fact_sales(billing_location_key);
CREATE INDEX idx_fact_sales_invoice_date ON datamart.fact_sales(invoice_date);
CREATE INDEX idx_fact_sales_year_month ON datamart.fact_sales(date_key, customer_key);
CREATE INDEX idx_fact_sales_customer_date ON datamart.fact_sales(customer_key, date_key);

COMMENT ON TABLE datamart.fact_sales IS 'Table de faits des ventes agrégées au niveau facture';

-- ----------------------------------------------------------------------------------------
-- FACT_INVOICE_LINE - Table de faits détaillée (niveau ligne atomique)
-- ----------------------------------------------------------------------------------------
\echo '📋 Création fact_invoice_line...'

CREATE TABLE datamart.fact_invoice_line (
    invoice_line_key SERIAL PRIMARY KEY,
    
    -- Clés de dimensions (Foreign Keys)
    date_key INT NOT NULL REFERENCES datamart.dim_date(date_key),
    customer_key INT NOT NULL REFERENCES datamart.dim_customer(customer_key),
    employee_key INT NOT NULL REFERENCES datamart.dim_employee(employee_key),
    track_key INT NOT NULL REFERENCES datamart.dim_track(track_key),
    billing_location_key INT REFERENCES datamart.dim_location(location_key),
    
    -- Référence à la table de faits agrégée
    sales_key INT REFERENCES datamart.fact_sales(sales_key),
    
    -- Dimensions dégénérées
    invoice_id INT NOT NULL,
    invoice_line_id INT NOT NULL UNIQUE,
    invoice_hash_key CHAR(32) NOT NULL,
    invoice_line_hash_key CHAR(32) NOT NULL,
    
    -- Mesures additives
    quantity INT NOT NULL CHECK (quantity > 0),
    unit_price NUMERIC(10,2) NOT NULL CHECK (unit_price >= 0),
    line_total NUMERIC(12,2) NOT NULL CHECK (line_total >= 0),
    
    -- Mesures dérivées
    discount_amount NUMERIC(12,2) DEFAULT 0,
    
    -- Timestamps
    invoice_date TIMESTAMP NOT NULL,
    
    -- Métadonnées
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- Index pour optimiser les requêtes BI
CREATE INDEX idx_fact_line_date ON datamart.fact_invoice_line(date_key);
CREATE INDEX idx_fact_line_customer ON datamart.fact_invoice_line(customer_key);
CREATE INDEX idx_fact_line_employee ON datamart.fact_invoice_line(employee_key);
CREATE INDEX idx_fact_line_track ON datamart.fact_invoice_line(track_key);
CREATE INDEX idx_fact_line_invoice ON datamart.fact_invoice_line(invoice_id);
CREATE INDEX idx_fact_line_sales ON datamart.fact_invoice_line(sales_key);
CREATE INDEX idx_fact_line_track_date ON datamart.fact_invoice_line(track_key, date_key);

COMMENT ON TABLE datamart.fact_invoice_line IS 'Table de faits détaillée au niveau ligne de facture (granularité atomique)';

-- ========================================================================================
-- 4. VUES D'ALIMENTATION (depuis Data Vault vers Star Schema)
-- ========================================================================================

\echo '🔄 Création des vues d''alimentation...'

-- ----------------------------------------------------------------------------------------
-- Vue : Customers actuels depuis Data Vault
-- ----------------------------------------------------------------------------------------
CREATE OR REPLACE VIEW datamart.vw_dv_customers_current AS
SELECT 
    hc.CustomerHashKey as customer_hash_key,
    hc.CustomerId as customer_id,
    sc.CustomerFirstName as first_name,
    sc.CustomerLastName as last_name,
    sc.CustomerEmail as email,
    sc.CustomerPhone as phone,
    scl.CustomerAddress as address,
    scl.CustomerCity as city,
    scl.CustomerState as state,
    scl.CustomerCountry as country,
    scl.CustomerPostalCode as postal_code,
    CASE 
        WHEN scl.CustomerCountry IN ('USA', 'Canada') THEN 'North America'
        WHEN scl.CustomerCountry IN ('Brazil', 'Argentina', 'Chile') THEN 'South America'
        WHEN scl.CustomerCountry IN ('France', 'Germany', 'United Kingdom', 'Spain', 'Italy', 'Portugal', 'Belgium', 'Netherlands', 'Czech Republic', 'Austria', 'Denmark', 'Finland', 'Norway', 'Sweden', 'Poland', 'Ireland') THEN 'Europe'
        WHEN scl.CustomerCountry IN ('India') THEN 'Asia'
        WHEN scl.CustomerCountry IN ('Australia') THEN 'Oceania'
        ELSE 'Other'
    END as region,
    CASE 
        WHEN scl.CustomerCountry IN ('USA', 'Canada', 'Brazil', 'Argentina', 'Chile') THEN 'Americas'
        WHEN scl.CustomerCountry IN ('France', 'Germany', 'United Kingdom', 'Spain', 'Italy', 'Portugal', 'Belgium', 'Netherlands', 'Czech Republic', 'Austria', 'Denmark', 'Finland', 'Norway', 'Sweden', 'Poland', 'Ireland') THEN 'Europe'
        WHEN scl.CustomerCountry IN ('India') THEN 'Asia'
        WHEN scl.CustomerCountry IN ('Australia') THEN 'Oceania'
        ELSE 'Other'
    END as continent,
    sc.LoadDate as effective_date,
    sc.LoadEndDate as expiration_date,
    sc.IsActive as is_current
FROM HUB_Customer hc
INNER JOIN SAT_Customer sc ON hc.CustomerHashKey = sc.CustomerHashKey
LEFT JOIN LINK_CustomerLocation lcl ON hc.CustomerHashKey = lcl.CustomerHashKey
LEFT JOIN SAT_CustomerLocation scl ON lcl.LocationHashKey = scl.LocationHashKey 
    AND scl.IsActive = TRUE
WHERE sc.IsActive = TRUE;

-- ----------------------------------------------------------------------------------------
-- Vue : Employees actuels depuis Data Vault
-- ----------------------------------------------------------------------------------------
CREATE OR REPLACE VIEW datamart.vw_dv_employees_current AS
SELECT 
    he.EmployeeHashKey as employee_hash_key,
    he.EmployeeId as employee_id,
    se.EmployeeFirstName as first_name,
    se.EmployeeLastName as last_name,
    se.EmployeeEmail as email,
    se.EmployeePhone as phone,
    NULL as fax,
    st.TitleName as title,
    se.EmployeeHireDate as hire_date,
    se.EmployeeBirthDate as birth_date,
    sel.EmployeeAddress as address,
    sel.EmployeeCity as city,
    sel.EmployeeState as state,
    sel.EmployeeCountry as country,
    sel.EmployeePostalCode as postal_code,
    mgr.EmployeeId as reports_to_id,
    COALESCE(mgr_sat.EmployeeFirstName || ' ' || mgr_sat.EmployeeLastName, '') as manager_name,
    se.LoadDate as effective_date,
    se.LoadEndDate as expiration_date,
    se.IsActive as is_current
FROM HUB_Employee he
INNER JOIN SAT_Employee se ON he.EmployeeHashKey = se.EmployeeHashKey
LEFT JOIN LINK_EmployeeTitle let ON he.EmployeeHashKey = let.EmployeeHashKey
LEFT JOIN HUB_Title ht ON let.TitleHashKey = ht.TitleHashKey
LEFT JOIN SAT_Title st ON ht.TitleHashKey = st.TitleHashKey AND st.IsActive = TRUE
LEFT JOIN LINK_EmployeeLocation lel ON he.EmployeeHashKey = lel.EmployeeHashKey
LEFT JOIN SAT_EmployeeLocation sel ON lel.LocationHashKey = sel.LocationHashKey AND sel.IsActive = TRUE
LEFT JOIN LINK_EmployeeManager lem ON he.EmployeeHashKey = lem.EmployeeHashKey
LEFT JOIN HUB_Employee mgr ON lem.ManagerHashKey = mgr.EmployeeHashKey
LEFT JOIN SAT_Employee mgr_sat ON mgr.EmployeeHashKey = mgr_sat.EmployeeHashKey AND mgr_sat.IsActive = TRUE
WHERE se.IsActive = TRUE;

-- ----------------------------------------------------------------------------------------
-- Vue : Tracks actuels depuis Data Vault
-- ----------------------------------------------------------------------------------------
CREATE OR REPLACE VIEW datamart.vw_dv_tracks_current AS
SELECT 
    ht.TrackHashKey as track_hash_key,
    ht.TrackId as track_id,
    st.TrackName as track_name,
    st.TrackComposer as composer,
    st.TrackDuration as duration_ms,
    st.UnitPrice as unit_price,
    st.LoadDate as effective_date,
    st.LoadEndDate as expiration_date,
    st.IsActive as is_current
FROM HUB_Track ht
INNER JOIN SAT_Track st ON ht.TrackHashKey = st.TrackHashKey
WHERE st.IsActive = TRUE;

-- ----------------------------------------------------------------------------------------
-- Vue : Invoices depuis Data Vault
-- ----------------------------------------------------------------------------------------
CREATE OR REPLACE VIEW datamart.vw_dv_invoices AS
SELECT 
    hi.InvoiceHashKey as invoice_hash_key,
    hi.InvoiceId as invoice_id,
    si.InvoiceDate::TIMESTAMP as invoice_date,
    TO_CHAR(si.InvoiceDate::DATE, 'YYYYMMDD')::INT as date_key,
    si.InvoiceTotal as total_amount,
    COALESCE(si.TaxAmount, 0) as tax_amount,
    
    -- Customer
    hc.CustomerHashKey as customer_hash_key,
    hc.CustomerId as customer_id,
    
    -- Employee
    he.EmployeeHashKey as employee_hash_key,
    he.EmployeeId as employee_id,
    
    -- Billing Location
    sbl.BillingAddress as billing_address,
    sbl.BillingCity as billing_city,
    sbl.BillingState as billing_state,
    sbl.BillingCountry as billing_country,
    sbl.BillingPostalCode as billing_postal_code
    
FROM HUB_Invoice hi
INNER JOIN SAT_Invoice si ON hi.InvoiceHashKey = si.InvoiceHashKey AND si.IsActive = TRUE
INNER JOIN LINK_CustomerInvoice lci ON hi.InvoiceHashKey = lci.InvoiceHashKey
INNER JOIN HUB_Customer hc ON lci.CustomerHashKey = hc.CustomerHashKey
INNER JOIN LINK_EmployeeInvoice lei ON hi.InvoiceHashKey = lei.InvoiceHashKey
INNER JOIN HUB_Employee he ON lei.EmployeeHashKey = he.EmployeeHashKey
LEFT JOIN LINK_CustomerLocation lcl ON hc.CustomerHashKey = lcl.CustomerHashKey
LEFT JOIN SAT_BillingLocation sbl ON lcl.LocationHashKey = sbl.LocationHashKey AND sbl.IsActive = TRUE;

-- ----------------------------------------------------------------------------------------
-- Vue : Invoice Lines depuis Data Vault
-- ----------------------------------------------------------------------------------------
CREATE OR REPLACE VIEW datamart.vw_dv_invoice_lines AS
SELECT 
    hil.InvoiceLineHashKey as invoice_line_hash_key,
    hil.InvoiceLineId as invoice_line_id,
    sil.Quantity as quantity,
    sil.UnitPrice as unit_price,
    sil.LineTotal as line_total,
    
    -- Invoice
    hi.InvoiceHashKey as invoice_hash_key,
    hi.InvoiceId as invoice_id,
    si.InvoiceDate::TIMESTAMP as invoice_date,
    TO_CHAR(si.InvoiceDate::DATE, 'YYYYMMDD')::INT as date_key,
    
    -- Track
    ht.TrackHashKey as track_hash_key,
    ht.TrackId as track_id,
    
    -- Customer (via Invoice)
    hc.CustomerHashKey as customer_hash_key,
    hc.CustomerId as customer_id,
    
    -- Employee (via Invoice)
    he.EmployeeHashKey as employee_hash_key,
    he.EmployeeId as employee_id,
    
    -- Billing Location
    sbl.BillingCity as billing_city,
    sbl.BillingState as billing_state,
    sbl.BillingCountry as billing_country,
    sbl.BillingPostalCode as billing_postal_code
    
FROM HUB_InvoiceLine hil
INNER JOIN SAT_InvoiceLine sil ON hil.InvoiceLineHashKey = sil.InvoiceLineHashKey AND sil.IsActive = TRUE
INNER JOIN LINK_InvoiceInvoiceLine liil ON hil.InvoiceLineHashKey = liil.InvoiceLineHashKey
INNER JOIN HUB_Invoice hi ON liil.InvoiceHashKey = hi.InvoiceHashKey
INNER JOIN SAT_Invoice si ON hi.InvoiceHashKey = si.InvoiceHashKey AND si.IsActive = TRUE
INNER JOIN LINK_InvoiceLineTrack lilt ON hil.InvoiceLineHashKey = lilt.InvoiceLineHashKey
INNER JOIN HUB_Track ht ON lilt.TrackHashKey = ht.TrackHashKey
INNER JOIN LINK_CustomerInvoice lci ON hi.InvoiceHashKey = lci.InvoiceHashKey
INNER JOIN HUB_Customer hc ON lci.CustomerHashKey = hc.CustomerHashKey
INNER JOIN LINK_EmployeeInvoice lei ON hi.InvoiceHashKey = lei.InvoiceHashKey
INNER JOIN HUB_Employee he ON lei.EmployeeHashKey = he.EmployeeHashKey
LEFT JOIN LINK_CustomerLocation lcl ON hc.CustomerHashKey = lcl.CustomerHashKey
LEFT JOIN SAT_BillingLocation sbl ON lcl.LocationHashKey = sbl.LocationHashKey AND sbl.IsActive = TRUE;

-- ========================================================================================
-- 5. FONCTIONS DE CHARGEMENT DU DATAMART
-- ========================================================================================

\echo '⚙️  Création des fonctions de chargement...'

-- ----------------------------------------------------------------------------------------
-- Fonction 1: Charger dim_date (2009-2014)
-- ----------------------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION datamart.load_dim_date()
RETURNS INTEGER
LANGUAGE plpgsql
AS $$
DECLARE
    v_count INTEGER := 0;
BEGIN
    INSERT INTO datamart.dim_date (
        date_key, date_actual, day_of_week, day_name, day_name_short,
        day_of_month, day_of_year, week_of_year, week_of_month,
        month_number, month_name, month_name_short,
        quarter, quarter_name, year, is_weekend, is_business_day,
        fiscal_year, fiscal_quarter, fiscal_month
    )
    SELECT 
        TO_CHAR(date_actual, 'YYYYMMDD')::INT as date_key,
        date_actual,
        EXTRACT(DOW FROM date_actual)::INT as day_of_week,
        TRIM(TO_CHAR(date_actual, 'Day')) as day_name,
        UPPER(TO_CHAR(date_actual, 'Dy')) as day_name_short,
        EXTRACT(DAY FROM date_actual)::INT as day_of_month,
        EXTRACT(DOY FROM date_actual)::INT as day_of_year,
        EXTRACT(WEEK FROM date_actual)::INT as week_of_year,
        ((EXTRACT(DAY FROM date_actual)::INT - 1) / 7) + 1 as week_of_month,
        EXTRACT(MONTH FROM date_actual)::INT as month_number,
        TRIM(TO_CHAR(date_actual, 'Month')) as month_name,
        UPPER(TO_CHAR(date_actual, 'Mon')) as month_name_short,
        EXTRACT(QUARTER FROM date_actual)::INT as quarter,
        'Q' || EXTRACT(QUARTER FROM date_actual)::TEXT as quarter_name,
        EXTRACT(YEAR FROM date_actual)::INT as year,
        EXTRACT(DOW FROM date_actual) IN (0, 6) as is_weekend,
        EXTRACT(DOW FROM date_actual) NOT IN (0, 6) as is_business_day,
        CASE 
            WHEN EXTRACT(MONTH FROM date_actual) >= 4 THEN EXTRACT(YEAR FROM date_actual)::INT
            ELSE EXTRACT(YEAR FROM date_actual)::INT - 1
        END as fiscal_year,
        CASE 
            WHEN EXTRACT(MONTH FROM date_actual) IN (4,5,6) THEN 1
            WHEN EXTRACT(MONTH FROM date_actual) IN (7,8,9) THEN 2
            WHEN EXTRACT(MONTH FROM date_actual) IN (10,11,12) THEN 3
            ELSE 4
        END as fiscal_quarter,
        CASE 
            WHEN EXTRACT(MONTH FROM date_actual) >= 4 THEN EXTRACT(MONTH FROM date_actual)::INT - 3
            ELSE EXTRACT(MONTH FROM date_actual)::INT + 9
        END as fiscal_month
    FROM generate_series(
        '2009-01-01'::DATE,
        '2014-12-31'::DATE,
        '1 day'::INTERVAL
    ) as date_actual
    ON CONFLICT (date_key) DO NOTHING;
    
    GET DIAGNOSTICS v_count = ROW_COUNT;
    RETURN v_count;
END;
$$;

-- ----------------------------------------------------------------------------------------
-- Fonction 2: Charger dim_customer
-- ----------------------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION datamart.load_dim_customer()
RETURNS INTEGER
LANGUAGE plpgsql
AS $$
DECLARE
    v_count INTEGER := 0;
BEGIN
    INSERT INTO datamart.dim_customer (
        customer_id, customer_hash_key, first_name, last_name, 
        email, phone, address, city, state, country, postal_code,
        region, continent, effective_date, expiration_date, is_current
    )
    SELECT 
        customer_id, customer_hash_key, first_name, last_name,
        email, phone, address, city, state, country, postal_code,
        region, continent, effective_date, expiration_date, is_current
    FROM datamart.vw_dv_customers_current
    ON CONFLICT DO NOTHING;
    
    GET DIAGNOSTICS v_count = ROW_COUNT;
    RETURN v_count;
END;
$$;

-- ----------------------------------------------------------------------------------------
-- Fonction 3: Charger dim_employee
-- ----------------------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION datamart.load_dim_employee()
RETURNS INTEGER
LANGUAGE plpgsql
AS $$
DECLARE
    v_count INTEGER := 0;
BEGIN
    INSERT INTO datamart.dim_employee (
        employee_id, employee_hash_key, first_name, last_name, email, phone, fax,
        title, hire_date, birth_date, address, city, state, country, postal_code,
        reports_to_id, manager_name, effective_date, expiration_date, is_current
    )
    SELECT 
        employee_id, employee_hash_key, first_name, last_name, email, phone, fax,
        title, hire_date, birth_date, address, city, state, country, postal_code,
        reports_to_id, manager_name, effective_date, expiration_date, is_current
    FROM datamart.vw_dv_employees_current
    ON CONFLICT DO NOTHING;
    
    GET DIAGNOSTICS v_count = ROW_COUNT;
    RETURN v_count;
END;
$$;

-- ----------------------------------------------------------------------------------------
-- Fonction 4: Charger dim_track
-- ----------------------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION datamart.load_dim_track()
RETURNS INTEGER
LANGUAGE plpgsql
AS $$
DECLARE
    v_count INTEGER := 0;
BEGIN
    INSERT INTO datamart.dim_track (
        track_id, track_hash_key, track_name, composer, duration_ms, unit_price,
        effective_date, expiration_date, is_current
    )
    SELECT 
        track_id, track_hash_key, track_name, composer, duration_ms, unit_price,
        effective_date, expiration_date, is_current
    FROM datamart.vw_dv_tracks_current
    ON CONFLICT DO NOTHING;
    
    GET DIAGNOSTICS v_count = ROW_COUNT;
    RETURN v_count;
END;
$$;

-- ----------------------------------------------------------------------------------------
-- Fonction 5: Charger dim_location
-- ----------------------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION datamart.load_dim_location()
RETURNS INTEGER
LANGUAGE plpgsql
AS $$
DECLARE
    v_count INTEGER := 0;
BEGIN
    INSERT INTO datamart.dim_location (city, state, country, postal_code, region, continent)
    SELECT DISTINCT
        billing_city as city,
        billing_state as state,
        billing_country as country,
        billing_postal_code as postal_code,
        CASE 
            WHEN billing_country IN ('USA', 'Canada') THEN 'North America'
            WHEN billing_country IN ('Brazil', 'Argentina', 'Chile') THEN 'South America'
            WHEN billing_country IN ('France', 'Germany', 'United Kingdom', 'Spain', 'Italy', 'Portugal', 'Belgium', 'Netherlands', 'Czech Republic', 'Austria', 'Denmark', 'Finland', 'Norway', 'Sweden', 'Poland', 'Ireland') THEN 'Europe'
            WHEN billing_country IN ('India') THEN 'Asia'
            WHEN billing_country IN ('Australia') THEN 'Oceania'
            ELSE 'Other'
        END as region,
        CASE 
            WHEN billing_country IN ('USA', 'Canada', 'Brazil', 'Argentina', 'Chile') THEN 'Americas'
            WHEN billing_country IN ('France', 'Germany', 'United Kingdom', 'Spain', 'Italy', 'Portugal', 'Belgium', 'Netherlands', 'Czech Republic', 'Austria', 'Denmark', 'Finland', 'Norway', 'Sweden', 'Poland', 'Ireland') THEN 'Europe'
            WHEN billing_country IN ('India') THEN 'Asia'
            WHEN billing_country IN ('Australia') THEN 'Oceania'
            ELSE 'Other'
        END as continent
    FROM datamart.vw_dv_invoices
    WHERE billing_city IS NOT NULL
    ON CONFLICT (city, COALESCE(state, ''), country, COALESCE(postal_code, '')) DO NOTHING;
    
    GET DIAGNOSTICS v_count = ROW_COUNT;
    RETURN v_count;
END;
$$;

-- ----------------------------------------------------------------------------------------
-- Fonction 6: Charger fact_sales (avec agrégation)
-- ----------------------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION datamart.load_fact_sales()
RETURNS INTEGER
LANGUAGE plpgsql
AS $$
DECLARE
    v_count INTEGER := 0;
BEGIN
    INSERT INTO datamart.fact_sales (
        date_key, customer_key, employee_key, billing_location_key,
        invoice_id, invoice_hash_key, total_amount, tax_amount,
        line_count, track_count, average_line_amount, average_track_price, invoice_date
    )
    SELECT 
        i.date_key,
        dc.customer_key,
        de.employee_key,
        dl.location_key as billing_location_key,
        i.invoice_id,
        i.invoice_hash_key,
        i.total_amount,
        i.tax_amount,
        COUNT(DISTINCT il.invoice_line_id) as line_count,
        COUNT(DISTINCT il.track_id) as track_count,
        AVG(il.line_total) as average_line_amount,
        AVG(il.unit_price) as average_track_price,
        i.invoice_date
    FROM datamart.vw_dv_invoices i
    INNER JOIN datamart.dim_customer dc ON i.customer_id = dc.customer_id AND dc.is_current = TRUE
    INNER JOIN datamart.dim_employee de ON i.employee_id = de.employee_id AND de.is_current = TRUE
    LEFT JOIN datamart.dim_location dl ON i.billing_city = dl.city 
        AND COALESCE(i.billing_state, '') = COALESCE(dl.state, '')
        AND i.billing_country = dl.country
    LEFT JOIN datamart.vw_dv_invoice_lines il ON i.invoice_id = il.invoice_id
    GROUP BY 
        i.date_key, dc.customer_key, de.employee_key, dl.location_key,
        i.invoice_id, i.invoice_hash_key, i.total_amount, i.tax_amount, i.invoice_date
    ON CONFLICT (invoice_id) DO UPDATE SET
        updated_at = CURRENT_TIMESTAMP;
    
    GET DIAGNOSTICS v_count = ROW_COUNT;
    RETURN v_count;
END;
$$;

-- ----------------------------------------------------------------------------------------
-- Fonction 7: Charger fact_invoice_line (granularité atomique)
-- ----------------------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION datamart.load_fact_invoice_line()
RETURNS INTEGER
LANGUAGE plpgsql
AS $$
DECLARE
    v_count INTEGER := 0;
BEGIN
    INSERT INTO datamart.fact_invoice_line (
        date_key, customer_key, employee_key, track_key, billing_location_key,
        sales_key, invoice_id, invoice_line_id, invoice_hash_key, invoice_line_hash_key,
        quantity, unit_price, line_total, invoice_date
    )
    SELECT 
        il.date_key,
        dc.customer_key,
        de.employee_key,
        dt.track_key,
        dl.location_key as billing_location_key,
        fs.sales_key,
        il.invoice_id,
        il.invoice_line_id,
        il.invoice_hash_key,
        il.invoice_line_hash_key,
        il.quantity,
        il.unit_price,
        il.line_total,
        il.invoice_date
    FROM datamart.vw_dv_invoice_lines il
    INNER JOIN datamart.dim_customer dc ON il.customer_id = dc.customer_id AND dc.is_current = TRUE
    INNER JOIN datamart.dim_employee de ON il.employee_id = de.employee_id AND de.is_current = TRUE
    INNER JOIN datamart.dim_track dt ON il.track_id = dt.track_id AND dt.is_current = TRUE
    LEFT JOIN datamart.dim_location dl ON il.billing_city = dl.city 
        AND COALESCE(il.billing_state, '') = COALESCE(dl.state, '')
        AND il.billing_country = dl.country
    LEFT JOIN datamart.fact_sales fs ON il.invoice_id = fs.invoice_id
    ON CONFLICT (invoice_line_id) DO UPDATE SET
        updated_at = CURRENT_TIMESTAMP;
    
    GET DIAGNOSTICS v_count = ROW_COUNT;
    RETURN v_count;
END;
$$;

-- ----------------------------------------------------------------------------------------
-- Fonction principale: Chargement complet initial
-- ----------------------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION datamart.load_datamart_full()
RETURNS TABLE(
    etape VARCHAR(50),
    lignes_inserees INTEGER,
    statut VARCHAR(20),
    duree INTERVAL
)
LANGUAGE plpgsql
AS $$
DECLARE
    v_start TIMESTAMP;
    v_count INTEGER;
BEGIN
    RAISE NOTICE '================================================================================';
    RAISE NOTICE '🚀 CHARGEMENT COMPLET DU DATAMART';
    RAISE NOTICE '================================================================================';
    
    -- 1. dim_date
    v_start := clock_timestamp();
    v_count := datamart.load_dim_date();
    RETURN QUERY SELECT '1. dim_date'::VARCHAR(50), v_count, 'SUCCESS'::VARCHAR(20), clock_timestamp() - v_start;
    RAISE NOTICE '✅ dim_date: % lignes chargées', v_count;
    
    -- 2. dim_customer
    v_start := clock_timestamp();
    v_count := datamart.load_dim_customer();
    RETURN QUERY SELECT '2. dim_customer'::VARCHAR(50), v_count, 'SUCCESS'::VARCHAR(20), clock_timestamp() - v_start;
    RAISE NOTICE '✅ dim_customer: % lignes chargées', v_count;
    
    -- 3. dim_employee
    v_start := clock_timestamp();
    v_count := datamart.load_dim_employee();
    RETURN QUERY SELECT '3. dim_employee'::VARCHAR(50), v_count, 'SUCCESS'::VARCHAR(20), clock_timestamp() - v_start;
    RAISE NOTICE '✅ dim_employee: % lignes chargées', v_count;
    
    -- 4. dim_track
    v_start := clock_timestamp();
    v_count := datamart.load_dim_track();
    RETURN QUERY SELECT '4. dim_track'::VARCHAR(50), v_count, 'SUCCESS'::VARCHAR(20), clock_timestamp() - v_start;
    RAISE NOTICE '✅ dim_track: % lignes chargées', v_count;
    
    -- 5. dim_location
    v_start := clock_timestamp();
    v_count := datamart.load_dim_location();
    RETURN QUERY SELECT '5. dim_location'::VARCHAR(50), v_count, 'SUCCESS'::VARCHAR(20), clock_timestamp() - v_start;
    RAISE NOTICE '✅ dim_location: % lignes chargées', v_count;
    
    -- 6. fact_sales
    v_start := clock_timestamp();
    v_count := datamart.load_fact_sales();
    RETURN QUERY SELECT '6. fact_sales'::VARCHAR(50), v_count, 'SUCCESS'::VARCHAR(20), clock_timestamp() - v_start;
    RAISE NOTICE '✅ fact_sales: % lignes chargées', v_count;
    
    -- 7. fact_invoice_line
    v_start := clock_timestamp();
    v_count := datamart.load_fact_invoice_line();
    RETURN QUERY SELECT '7. fact_invoice_line'::VARCHAR(50), v_count, 'SUCCESS'::VARCHAR(20), clock_timestamp() - v_start;
    RAISE NOTICE '✅ fact_invoice_line: % lignes chargées', v_count;
    
    RAISE NOTICE '================================================================================';
    RAISE NOTICE '🎉 CHARGEMENT TERMINÉ AVEC SUCCÈS!';
    RAISE NOTICE '================================================================================';
END;
$$;

-- ========================================================================================
-- 6. VUES DE MONITORING ET STATISTIQUES
-- ========================================================================================

\echo '📊 Création des vues de monitoring...'

-- Vue de statistiques des dimensions
CREATE OR REPLACE VIEW datamart.vw_dimension_stats AS
SELECT 
    'dim_date' as dimension,
    COUNT(*) as total_rows,
    COUNT(*) as current_rows,
    COUNT(*) as unique_keys,
    pg_size_pretty(pg_total_relation_size('datamart.dim_date')) as table_size
FROM datamart.dim_date
UNION ALL
SELECT 
    'dim_customer',
    COUNT(*),
    COUNT(*) FILTER (WHERE is_current = TRUE),
    COUNT(DISTINCT customer_id),
    pg_size_pretty(pg_total_relation_size('datamart.dim_customer'))
FROM datamart.dim_customer
UNION ALL
SELECT 
    'dim_employee',
    COUNT(*),
    COUNT(*) FILTER (WHERE is_current = TRUE),
    COUNT(DISTINCT employee_id),
    pg_size_pretty(pg_total_relation_size('datamart.dim_employee'))
FROM datamart.dim_employee
UNION ALL
SELECT 
    'dim_track',
    COUNT(*),
    COUNT(*) FILTER (WHERE is_current = TRUE),
    COUNT(DISTINCT track_id),
    pg_size_pretty(pg_total_relation_size('datamart.dim_track'))
FROM datamart.dim_track
UNION ALL
SELECT 
    'dim_location',
    COUNT(*),
    COUNT(*),
    COUNT(*),
    pg_size_pretty(pg_total_relation_size('datamart.dim_location'))
FROM datamart.dim_location;

-- Vue de statistiques des faits
CREATE OR REPLACE VIEW datamart.vw_fact_stats AS
SELECT 
    'fact_sales' as fact_table,
    COUNT(*) as total_rows,
    SUM(total_amount) as total_sales,
    AVG(total_amount) as avg_sales,
    MIN(invoice_date)::DATE as min_date,
    MAX(invoice_date)::DATE as max_date,
    pg_size_pretty(pg_total_relation_size('datamart.fact_sales')) as table_size
FROM datamart.fact_sales
UNION ALL
SELECT 
    'fact_invoice_line',
    COUNT(*),
    SUM(line_total),
    AVG(line_total),
    MIN(invoice_date)::DATE,
    MAX(invoice_date)::DATE,
    pg_size_pretty(pg_total_relation_size('datamart.fact_invoice_line'))
FROM datamart.fact_invoice_line;

-- ========================================================================================
-- 7. COMMENTAIRES
-- ========================================================================================

COMMENT ON FUNCTION datamart.load_datamart_full() IS 'Chargement complet du datamart depuis le Data Vault';
COMMENT ON VIEW datamart.vw_dimension_stats IS 'Statistiques des tables de dimensions';
COMMENT ON VIEW datamart.vw_fact_stats IS 'Statistiques des tables de faits';

-- ========================================================================================
-- FIN DU SCRIPT
-- ========================================================================================

\echo ''
\echo '================================================================================'
\echo '✅ SCHÉMA EN ÉTOILE CRÉÉ AVEC SUCCÈS! (VERSION CORRIGÉE)'
\echo '================================================================================'
\echo ''
\echo '📌 PROCHAINES ÉTAPES:'
\echo ''
\echo '1️⃣  Charger les données:'
\echo '   SELECT * FROM datamart.load_datamart_full();'
\echo ''
\echo '2️⃣  Vérifier les statistiques:'
\echo '   SELECT * FROM datamart.vw_dimension_stats;'
\echo '   SELECT * FROM datamart.vw_fact_stats;'
\echo ''
\echo '3️⃣  Requêtes business disponibles dans les prochaines étapes!'
\echo ''
\echo '================================================================================'
