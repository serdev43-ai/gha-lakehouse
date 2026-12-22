# Cloud mapping

The design uses Databricks Free Edition, but every part has a direct counterpart elsewhere. This is a map for planning, not something this project has deployed. Product names change, so check the current docs before relying on a cell.

| This project (Databricks Free Edition) | Azure Databricks | Microsoft Fabric | AWS (EMR / Glue / Databricks on AWS) |
|---|---|---|---|
| UC Volume `landing` (upload via SDK) | ADLS Gen2 container + UC external location / volume | OneLake Lakehouse `Files/` | S3 bucket + UC external location (or Glue Data Catalog) |
| Downloader in GitHub Actions | Azure Data Factory / Fabric-style Copy activity, Azure Functions, or Databricks job with open egress | Data Factory pipeline (Copy activity) or Dataflow Gen2 / notebook | AWS Lambda / Step Functions / Glue Python shell job, MWAA |
| Auto Loader (cloudFiles) | Auto Loader with file notification mode (Event Grid + Queue Storage) | Spark notebooks reading `Files/` (no Auto Loader; use Structured Streaming file source or Eventstream) | Auto Loader with SQS/SNS notifications; on EMR : Structured Streaming file source |
| Delta tables (bronze/silver/gold) | Same (Delta on ADLS) | Delta tables in OneLake (Lakehouse `Tables/`), V-Order | Delta on S3, or Apache Iceberg with Glue catalog / S3 Tables (Athena, EMR) |
| Unity Catalog, one catalog per target | Unity Catalog + Entra ID groups; Microsoft Purview integration | Workspace roles, OneLake security, Purview | Unity Catalog, or Lake Formation permissions + Glue Data Catalog |
| Data contracts and gating in PySpark (Lakeflow expectations not used yet) | Same, or Lakeflow pipeline expectations | Data quality via notebooks / Great Expectations; Materialized lake views (check current status) | Glue Data Quality (DQDL), Deequ on EMR |
| Lakeflow Jobs | Same; or ADF orchestrating Databricks activities | Data Factory pipelines, notebook scheduling | Step Functions, MWAA (Airflow) with Databricks/EMR operators, EventBridge schedules |
| Databricks Asset Bundles + GitHub Actions | Same + Azure DevOps Pipelines alternative; Terraform `azurerm` + `databricks` providers | Fabric Git integration + deployment pipelines (fabric-cicd library) | Same bundles; Terraform `aws` + `databricks`; CodePipeline alternative |
| SQL warehouse + AI/BI dashboard, static export | Databricks SQL + AI/BI or Power BI (DirectQuery / Direct Lake via Fabric mirroring) | SQL analytics endpoint + Power BI Direct Lake semantic model | Databricks SQL, Athena + QuickSight, Redshift Spectrum |
| Liquid clustering and OPTIMIZE (Z-ORDER only in the benchmark) | Same | V-Order + OPTIMIZE in Fabric Spark | Same on Databricks; Iceberg sort orders / compaction on EMR |
| CDF incremental gold | Same | Delta CDF readable in Fabric Spark | Same on Databricks; Iceberg incremental reads / changelog views |
| Secrets in GitHub + .env | Azure Key Vault-backed secret scopes, managed identity | Workspace identity, Key Vault references | AWS Secrets Manager, IAM roles |

**On Azure**, files would land in ADLS Gen2 with Data Factory or a Databricks job. Auto Loader would use file notifications, Unity Catalog would use Entra ID groups, the same bundle would deploy from GitHub Actions or Azure DevOps, and Power BI would read gold.

**In Fabric**, gold would live in a OneLake lakehouse with a Direct Lake semantic model. Auto Loader is the main thing to replace, and the manifest written at ingestion already lists which files are new.
