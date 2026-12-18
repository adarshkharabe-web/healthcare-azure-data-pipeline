-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Gold layer: reporting views on top of Silver
-- MAGIC 5 dimension views, 5 fact views and 6 KPI summary views. Deleted records are excluded. Patient and clinician names and exact birth dates are not exposed.

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS gold;

-- COMMAND ----------
-- Dimension views

CREATE OR REPLACE VIEW gold.dim_hospital AS
SELECT hospital_id, hospital_name, city, region, time_zone
FROM silver.hospitals
WHERE NOT COALESCE(CAST(is_deleted AS BOOLEAN), FALSE);

-- COMMAND ----------

CREATE OR REPLACE VIEW gold.dim_department AS
SELECT department_id, hospital_id, department_name, specialty
FROM silver.departments
WHERE NOT COALESCE(CAST(is_deleted AS BOOLEAN), FALSE);

-- COMMAND ----------

CREATE OR REPLACE VIEW gold.dim_provider AS
SELECT provider_id, department_id, specialty
FROM silver.providers
WHERE NOT COALESCE(CAST(is_deleted AS BOOLEAN), FALSE);

-- COMMAND ----------

CREATE OR REPLACE VIEW gold.dim_patient AS
SELECT patient_id,
       gender,
       city,
       CASE
         WHEN FLOOR(MONTHS_BETWEEN(CURRENT_DATE(), birth_date) / 12) < 18 THEN '0-17'
         WHEN FLOOR(MONTHS_BETWEEN(CURRENT_DATE(), birth_date) / 12) < 40 THEN '18-39'
         WHEN FLOOR(MONTHS_BETWEEN(CURRENT_DATE(), birth_date) / 12) < 60 THEN '40-59'
         ELSE '60+'
       END AS age_band
FROM silver.patients
WHERE NOT COALESCE(CAST(is_deleted AS BOOLEAN), FALSE);

-- COMMAND ----------

CREATE OR REPLACE VIEW gold.dim_insurance_plan AS
SELECT plan_id, payer_name, plan_name, plan_type
FROM silver.insurance_plans
WHERE NOT COALESCE(CAST(is_deleted AS BOOLEAN), FALSE);

-- COMMAND ----------
-- Fact views (one row per source record; joins use primary keys, so rows are never multiplied)

CREATE OR REPLACE VIEW gold.fact_appointment AS
SELECT a.appointment_id,
       a.patient_id,
       a.provider_id,
       a.department_id,
       d.hospital_id,
       a.scheduled_at,
       CAST(a.scheduled_at AS DATE) AS appointment_date,
       a.booked_at,
       a.checked_in_at,
       a.seen_at,
       a.status,
       CASE WHEN a.status = 'COMPLETED'
                 AND a.checked_in_at IS NOT NULL
                 AND a.seen_at IS NOT NULL
                 AND a.seen_at >= a.checked_in_at
            THEN TIMESTAMPDIFF(MINUTE, a.checked_in_at, a.seen_at)
       END AS waiting_minutes
FROM silver.appointments a
LEFT JOIN silver.departments d ON d.department_id = a.department_id
WHERE NOT COALESCE(CAST(a.is_deleted AS BOOLEAN), FALSE);

-- COMMAND ----------

CREATE OR REPLACE VIEW gold.fact_encounter AS
SELECT e.encounter_id,
       e.patient_id,
       e.provider_id,
       e.department_id,
       d.hospital_id,
       e.appointment_id,
       e.plan_id,
       e.encounter_type,
       e.admitted_at,
       e.discharged_at,
       DATE_TRUNC('month', e.discharged_at) AS discharge_month,
       e.primary_diagnosis_code,
       e.status,
       CASE WHEN e.status = 'CLOSED'
                 AND e.encounter_type = 'INPATIENT'
                 AND e.discharged_at IS NOT NULL
                 AND e.discharged_at >= e.admitted_at
            THEN TIMESTAMPDIFF(MINUTE, e.admitted_at, e.discharged_at) / 1440.0
       END AS stay_days
FROM silver.encounters e
LEFT JOIN silver.departments d ON d.department_id = e.department_id
WHERE NOT COALESCE(CAST(e.is_deleted AS BOOLEAN), FALSE);

-- COMMAND ----------

CREATE OR REPLACE VIEW gold.fact_claim AS
SELECT c.claim_id,
       c.encounter_id,
       c.plan_id,
       p.payer_name,
       e.department_id,
       d.hospital_id,
       c.submitted_at,
       DATE_TRUNC('month', c.submitted_at) AS submission_month,
       c.adjudicated_at,
       c.status,
       c.billed_amount,
       c.allowed_amount,
       c.paid_amount,
       c.currency_code,
       c.denial_reason
FROM silver.claims c
LEFT JOIN silver.encounters e ON e.encounter_id = c.encounter_id
LEFT JOIN silver.departments d ON d.department_id = e.department_id
LEFT JOIN silver.insurance_plans p ON p.plan_id = c.plan_id
WHERE NOT COALESCE(CAST(c.is_deleted AS BOOLEAN), FALSE);

-- COMMAND ----------

CREATE OR REPLACE VIEW gold.fact_prescription AS
SELECT rx.prescription_id,
       rx.encounter_id,
       e.patient_id,
       rx.provider_id,
       e.department_id,
       d.hospital_id,
       rx.medication_name,
       rx.dose_text,
       rx.frequency_code,
       rx.quantity_ordered,
       rx.ordered_at,
       DATE_TRUNC('month', rx.ordered_at) AS order_month,
       rx.status
FROM silver.prescriptions rx
LEFT JOIN silver.encounters e ON e.encounter_id = rx.encounter_id
LEFT JOIN silver.departments d ON d.department_id = e.department_id
WHERE NOT COALESCE(CAST(rx.is_deleted AS BOOLEAN), FALSE);

-- COMMAND ----------

CREATE OR REPLACE VIEW gold.fact_lab_result AS
SELECT l.lab_result_id,
       l.encounter_id,
       e.patient_id,
       l.provider_id,
       e.department_id,
       d.hospital_id,
       l.lab_order_number,
       l.test_code,
       l.test_name,
       l.numeric_value,
       l.text_value,
       l.unit_code,
       l.collected_at,
       CAST(l.collected_at AS DATE) AS collection_date,
       l.first_final_at,
       l.resulted_at,
       l.result_version,
       l.status,
       l.abnormal_flag,
       CASE WHEN l.status IN ('FINAL', 'CORRECTED')
                 AND l.collected_at IS NOT NULL
                 AND l.first_final_at IS NOT NULL
                 AND l.first_final_at >= l.collected_at
            THEN TIMESTAMPDIFF(MINUTE, l.collected_at, l.first_final_at)
       END AS turnaround_minutes
FROM silver.lab_results l
LEFT JOIN silver.encounters e ON e.encounter_id = l.encounter_id
LEFT JOIN silver.departments d ON d.department_id = e.department_id
WHERE NOT COALESCE(CAST(l.is_deleted AS BOOLEAN), FALSE);

-- COMMAND ----------
-- KPI 1: daily appointment summary.
-- No-show rate = NO_SHOW / (COMPLETED + NO_SHOW) x 100, blank when the denominator is zero.

CREATE OR REPLACE VIEW gold.kpi_appointment_summary AS
SELECT hospital_id, department_id, appointment_date,
       total_appointments, booked, completed, cancelled, no_show,
       CASE WHEN completed + no_show = 0 THEN NULL
            ELSE ROUND(100.0 * no_show / (completed + no_show), 2)
       END AS no_show_rate_pct
FROM (
  SELECT hospital_id, department_id, appointment_date,
         COUNT(*) AS total_appointments,
         SUM(CASE WHEN status = 'BOOKED' THEN 1 ELSE 0 END) AS booked,
         SUM(CASE WHEN status = 'COMPLETED' THEN 1 ELSE 0 END) AS completed,
         SUM(CASE WHEN status = 'CANCELLED' THEN 1 ELSE 0 END) AS cancelled,
         SUM(CASE WHEN status = 'NO_SHOW' THEN 1 ELSE 0 END) AS no_show
  FROM gold.fact_appointment
  GROUP BY hospital_id, department_id, appointment_date
) t;

-- COMMAND ----------
-- KPI 2: patient waiting time = minutes from check-in to first clinician contact (completed appointments with valid times).

CREATE OR REPLACE VIEW gold.kpi_waiting_time AS
SELECT hospital_id, department_id, appointment_date,
       ROUND(AVG(waiting_minutes), 2) AS avg_waiting_minutes,
       COUNT(*) AS appointments_included
FROM gold.fact_appointment
WHERE waiting_minutes IS NOT NULL
GROUP BY hospital_id, department_id, appointment_date;

-- COMMAND ----------
-- KPI 3: inpatient stay = CLOSED INPATIENT encounters with valid admission and discharge times, by discharge month.

CREATE OR REPLACE VIEW gold.kpi_inpatient_stay AS
SELECT hospital_id, department_id, discharge_month,
       COUNT(*) AS completed_stays,
       ROUND(AVG(stay_days), 2) AS avg_stay_days
FROM gold.fact_encounter
WHERE stay_days IS NOT NULL
GROUP BY hospital_id, department_id, discharge_month;

-- COMMAND ----------
-- KPI 4: claim summary (current claim status). Currencies are kept separate.
-- Denial rate = DENIED / (DENIED + APPROVED + PAID) x 100. Amounts exclude DRAFT and VOID claims.

CREATE OR REPLACE VIEW gold.kpi_claim_summary AS
SELECT hospital_id, payer_name, submission_month, currency_code,
       claims_draft, claims_submitted, claims_approved, claims_denied, claims_paid, claims_void,
       CASE WHEN claims_denied + claims_approved + claims_paid = 0 THEN NULL
            ELSE ROUND(100.0 * claims_denied / (claims_denied + claims_approved + claims_paid), 2)
       END AS denial_rate_pct,
       billed_amount, paid_amount,
       'current claim status' AS status_basis
FROM (
  SELECT hospital_id, payer_name, submission_month, currency_code,
         SUM(CASE WHEN status = 'DRAFT' THEN 1 ELSE 0 END) AS claims_draft,
         SUM(CASE WHEN status = 'SUBMITTED' THEN 1 ELSE 0 END) AS claims_submitted,
         SUM(CASE WHEN status = 'APPROVED' THEN 1 ELSE 0 END) AS claims_approved,
         SUM(CASE WHEN status = 'DENIED' THEN 1 ELSE 0 END) AS claims_denied,
         SUM(CASE WHEN status = 'PAID' THEN 1 ELSE 0 END) AS claims_paid,
         SUM(CASE WHEN status = 'VOID' THEN 1 ELSE 0 END) AS claims_void,
         SUM(CASE WHEN status NOT IN ('DRAFT', 'VOID') THEN billed_amount END) AS billed_amount,
         SUM(CASE WHEN status NOT IN ('DRAFT', 'VOID') THEN paid_amount END) AS paid_amount
  FROM gold.fact_claim
  GROUP BY hospital_id, payer_name, submission_month, currency_code
) t;

-- COMMAND ----------
-- KPI 5: lab turnaround = minutes from specimen collection to the first final result (FINAL and CORRECTED observations).

CREATE OR REPLACE VIEW gold.kpi_lab_turnaround AS
SELECT hospital_id, test_code, test_name, collection_date,
       COUNT(*) AS observations,
       ROUND(AVG(turnaround_minutes), 2) AS avg_turnaround_minutes
FROM gold.fact_lab_result
WHERE turnaround_minutes IS NOT NULL
GROUP BY hospital_id, test_code, test_name, collection_date;

-- COMMAND ----------
-- KPI 6: medication orders (ACTIVE and COMPLETED prescriptions). These are orders, not medicines dispensed or taken.

CREATE OR REPLACE VIEW gold.kpi_medication_orders AS
SELECT hospital_id, department_id, medication_name, order_month,
       COUNT(*) AS order_count,
       COUNT(DISTINCT patient_id) AS distinct_patients
FROM gold.fact_prescription
WHERE status IN ('ACTIVE', 'COMPLETED')
GROUP BY hospital_id, department_id, medication_name, order_month;
