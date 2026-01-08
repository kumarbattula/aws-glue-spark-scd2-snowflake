🏗 Architecture

S3 → AWS Glue (PySpark) → Snowflake

S3 stores daily customer snapshots

Glue detects changes using Spark

Snowflake stores full history with:

effective_from

effective_to

is_current

🔄 SCD-2 Logic Implemented

Initial load (Day-1)

Detect attribute changes

Expire old records

Insert new versions

Handle brand-new customers

Guarantee one is_current = TRUE

🧰 Tech Stack

AWS Glue (PySpark)

AWS S3

AWS Secrets Manager

Snowflake

Spark Snowflake Connector