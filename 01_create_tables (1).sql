-- Step 2: healthcaredb me 10 source tables

CREATE TABLE dbo.hospitals (
    [hospital_id] int NOT NULL,
    [hospital_name] nvarchar(100) NOT NULL,
    [city] nvarchar(60) NOT NULL,
    [region] varchar(40) NOT NULL,
    [time_zone] varchar(60) NOT NULL,
    [updated_at] datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME(),
    [is_deleted] bit NOT NULL DEFAULT 0,
    CONSTRAINT PK_hospitals PRIMARY KEY (hospital_id)
);

CREATE TABLE dbo.departments (
    [department_id] int NOT NULL,
    [hospital_id] int NOT NULL,
    [department_name] nvarchar(100) NOT NULL,
    [specialty] varchar(60) NOT NULL,
    [updated_at] datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME(),
    [is_deleted] bit NOT NULL DEFAULT 0,
    CONSTRAINT PK_departments PRIMARY KEY (department_id)
);

CREATE TABLE dbo.providers (
    [provider_id] int NOT NULL,
    [department_id] int NOT NULL,
    [provider_name] nvarchar(100) NOT NULL,
    [specialty] varchar(60) NOT NULL,
    [updated_at] datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME(),
    [is_deleted] bit NOT NULL DEFAULT 0,
    CONSTRAINT PK_providers PRIMARY KEY (provider_id)
);

CREATE TABLE dbo.patients (
    [patient_id] bigint NOT NULL,
    [patient_name] nvarchar(100) NOT NULL,
    [birth_date] date NOT NULL,
    [gender] varchar(20) NOT NULL,
    [city] nvarchar(60) NULL,
    [updated_at] datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME(),
    [is_deleted] bit NOT NULL DEFAULT 0,
    CONSTRAINT PK_patients PRIMARY KEY (patient_id)
);

CREATE TABLE dbo.insurance_plans (
    [plan_id] int NOT NULL,
    [payer_name] nvarchar(100) NOT NULL,
    [plan_name] nvarchar(100) NOT NULL,
    [plan_type] varchar(30) NOT NULL,
    [updated_at] datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME(),
    [is_deleted] bit NOT NULL DEFAULT 0,
    CONSTRAINT PK_insurance_plans PRIMARY KEY (plan_id)
);

CREATE TABLE dbo.appointments (
    [appointment_id] bigint NOT NULL,
    [patient_id] bigint NOT NULL,
    [provider_id] int NOT NULL,
    [department_id] int NOT NULL,
    [scheduled_at] datetime2(3) NOT NULL,
    [booked_at] datetime2(3) NOT NULL,
    [checked_in_at] datetime2(3) NULL,
    [seen_at] datetime2(3) NULL,
    [status] varchar(20) NOT NULL,
    [updated_at] datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME(),
    [is_deleted] bit NOT NULL DEFAULT 0,
    CONSTRAINT PK_appointments PRIMARY KEY (appointment_id)
);

CREATE TABLE dbo.encounters (
    [encounter_id] bigint NOT NULL,
    [patient_id] bigint NOT NULL,
    [provider_id] int NOT NULL,
    [department_id] int NOT NULL,
    [appointment_id] bigint NULL,
    [plan_id] int NULL,
    [encounter_type] varchar(20) NOT NULL,
    [admitted_at] datetime2(3) NOT NULL,
    [discharged_at] datetime2(3) NULL,
    [primary_diagnosis_code] varchar(20) NULL,
    [status] varchar(20) NOT NULL,
    [updated_at] datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME(),
    [is_deleted] bit NOT NULL DEFAULT 0,
    CONSTRAINT PK_encounters PRIMARY KEY (encounter_id)
);

CREATE TABLE dbo.claims (
    [claim_id] bigint NOT NULL,
    [encounter_id] bigint NOT NULL,
    [plan_id] int NOT NULL,
    [submitted_at] datetime2(3) NULL,
    [adjudicated_at] datetime2(3) NULL,
    [status] varchar(20) NOT NULL,
    [billed_amount] decimal(18,2) NOT NULL,
    [allowed_amount] decimal(18,2) NULL,
    [paid_amount] decimal(18,2) NOT NULL,
    [currency_code] char(3) NOT NULL,
    [denial_reason] varchar(100) NULL,
    [updated_at] datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME(),
    [is_deleted] bit NOT NULL DEFAULT 0,
    CONSTRAINT PK_claims PRIMARY KEY (claim_id)
);

CREATE TABLE dbo.prescriptions (
    [prescription_id] bigint NOT NULL,
    [encounter_id] bigint NOT NULL,
    [provider_id] int NOT NULL,
    [medication_name] nvarchar(100) NOT NULL,
    [dose_text] nvarchar(80) NOT NULL,
    [frequency_code] varchar(30) NOT NULL,
    [quantity_ordered] decimal(12,3) NOT NULL,
    [ordered_at] datetime2(3) NOT NULL,
    [status] varchar(20) NOT NULL,
    [updated_at] datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME(),
    [is_deleted] bit NOT NULL DEFAULT 0,
    CONSTRAINT PK_prescriptions PRIMARY KEY (prescription_id)
);

CREATE TABLE dbo.lab_results (
    [lab_result_id] bigint NOT NULL,
    [encounter_id] bigint NOT NULL,
    [provider_id] int NOT NULL,
    [lab_order_number] varchar(40) NOT NULL,
    [test_code] varchar(30) NOT NULL,
    [test_name] nvarchar(100) NOT NULL,
    [numeric_value] decimal(18,6) NULL,
    [text_value] nvarchar(200) NULL,
    [unit_code] varchar(30) NULL,
    [collected_at] datetime2(3) NULL,
    [first_final_at] datetime2(3) NULL,
    [resulted_at] datetime2(3) NOT NULL,
    [result_version] int NOT NULL,
    [status] varchar(25) NOT NULL,
    [abnormal_flag] varchar(10) NULL,
    [updated_at] datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME(),
    [is_deleted] bit NOT NULL DEFAULT 0,
    CONSTRAINT PK_lab_results PRIMARY KEY (lab_result_id)
);

