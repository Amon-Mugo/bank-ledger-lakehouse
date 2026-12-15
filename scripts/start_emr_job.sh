#!/usr/bin/env bash
# Submit one EMR Serverless job run for a bank-ledger-lakehouse Spark job.
# Usage: scripts/start_emr_job.sh <job_name> [job arguments...]
# Example: scripts/start_emr_job.sh bronze_ingest --source-dir s3://<raw-bucket>/out_dev

set -euo pipefail

readonly REGION="us-east-1"
readonly APPLICATION_ID="00gav199v48c7o09"
readonly EXECUTION_ROLE_NAME="bank-ledger-lakehouse-emr-execution"
readonly CODE_URI="s3://bank-ledger-lakehouse-curated-amon/code"
readonly ICEBERG_JAR="/usr/share/aws/iceberg/lib/iceberg-spark-runtime-4.0_2.13-1.10.1-amzn-0.jar"

print_usage() {
  echo "Usage: $0 <job_name> [job arguments...]" >&2
  echo "Example: $0 bronze_ingest --source-dir s3://<raw-bucket>/out_dev" >&2
}

build_spark_parameters() {
  local parameters=(
    "--py-files ${CODE_URI}/spark.zip"
    "--jars ${ICEBERG_JAR}"
    "--conf spark.driver.cores=1"
    "--conf spark.driver.memory=4g"
    "--conf spark.executor.cores=1"
    "--conf spark.executor.memory=4g"
    "--conf spark.executor.instances=2"
    "--conf spark.dynamicAllocation.enabled=false"
  )
  echo "${parameters[*]}"
}

build_entry_point_arguments() {
  python3 -c 'import json, sys; print(json.dumps(sys.argv[1:]))' "$@"
}

build_job_driver() {
  local job_name="$1"
  shift
  local spark_parameters entry_point_arguments
  spark_parameters="$(build_spark_parameters)"
  entry_point_arguments="$(build_entry_point_arguments "$@")"
  python3 - "${CODE_URI}/jobs/${job_name}.py" "${spark_parameters}" "${entry_point_arguments}" <<'PY'
import json
import sys

entry_point, spark_parameters, entry_point_arguments = sys.argv[1:4]
print(
    json.dumps(
        {
            "sparkSubmit": {
                "entryPoint": entry_point,
                "entryPointArguments": json.loads(entry_point_arguments),
                "sparkSubmitParameters": spark_parameters,
            }
        }
    )
)
PY
}

resolve_execution_role_arn() {
  local account_id
  account_id="$(aws sts get-caller-identity --query Account --output text)"
  echo "arn:aws:iam::${account_id}:role/${EXECUTION_ROLE_NAME}"
}

start_job_run() {
  local job_name="$1"
  shift
  local role_arn job_driver
  role_arn="$(resolve_execution_role_arn)"
  job_driver="$(build_job_driver "${job_name}" "$@")"
  aws emr-serverless start-job-run \
    --region "${REGION}" \
    --application-id "${APPLICATION_ID}" \
    --execution-role-arn "${role_arn}" \
    --name "${job_name}" \
    --job-driver "${job_driver}" \
    --query 'jobRunId' \
    --output text
}

main() {
  if [[ $# -lt 1 ]]; then
    print_usage
    exit 1
  fi
  start_job_run "$@"
}

main "$@"