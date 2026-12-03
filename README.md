# Patient Discharge Analytics

A portfolio/demo healthcare analytics pipeline using PySpark to combine admissions, treatments, and billing data.

## Pipeline
1. Read three source CSV datasets.
2. Parse admission/discharge dates and remove duplicate admission IDs.
3. Aggregate treatment costs by admission.
4. Join admissions, treatment totals, and billing.
5. Calculate length of stay and department-level operational/billing metrics.
6. Write curated and aggregated outputs to `output/`.

## Run
From this folder:

```bash
python -m venv .venv
# Windows PowerShell: .venv\Scripts\Activate.ps1
# macOS/Linux: source .venv/bin/activate
pip install -r requirements.txt
python src/pipeline.py
```

Java must be installed and available on PATH for local Spark.

## Data privacy
All included patient/admission identifiers and records are synthetic demo data, not real patient information. Never use identifiable patient data without appropriate authorization and safeguards.

## Cloud extension
This local demo can be extended with S3/Glue, Airflow orchestration, and Redshift reporting. No cloud resources are created or accessed by this project.
