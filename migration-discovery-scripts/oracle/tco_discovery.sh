#!/bin/bash

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/spinner.sh"

if [ $# -lt 1 ] || [ -z "$1" ]; then
  echo "[ERROR]: Missing Oracle connection string. Usage: $0 <ORACLE_CONN_STR>" >&2
  exit 1
fi

ORACLE_CONN="$1"
DURATION_DAYS=7
OUTPUT_DIR="./out"
ZIP_FILE="oracle_assessment_tco.zip"
DISCOVERY_SQLS=(
    "native/used-space-details.sql"     # CDB_SEGMENTS - used space
    "native/osstat.sql"                 # GV$OSSTAT - System statistics like NUM_CPUS
    "native/cell-config.sql"            # GV$CELL -  exadata cell configuration
    "native/db-info.sql"                # V$DATABASE - Database info
    "native/app-schemas-pdbs.sql"       # CDB_PDBS - Pluggable databases info
    "awr/sys-metric-history.sql"        # CDB_HIST_SYSMETRIC_HISTORY - historical system statistics like CPU usage
    "awr/segment-stats.sql"             # CDB_HIST_SEG_STAT - historical segment statistics
)
if [ -d "$SCRIPT_DIR/sql" ]; then
  DISCOVERY_SQL_DIR="$SCRIPT_DIR/sql"
else
  DISCOVERY_SQL_DIR="$SCRIPT_DIR/../../dumper/app/src/main/resources/oracle-stats/cdb"
fi
TMP_QUERY_FILE=".query.sql"
EXPORT_SCRIPT="$SCRIPT_DIR/export.sql"
SPINNER_PID=""

cleanup() {
  if [ -n "${SPINNER_PID:-}" ]; then
    stop_spinner "$SPINNER_PID"
    SPINNER_PID=""
  fi
  rm -f "$TMP_QUERY_FILE"
}
trap cleanup EXIT

if ! command -v sqlplus >/dev/null 2>&1; then
  echo "[ERROR]: 'sqlplus' command not found in PATH." >&2
  exit 1
fi
if ! command -v zip >/dev/null 2>&1; then
  echo "[ERROR]: 'zip' command not found in PATH." >&2
  exit 1
fi

if ! printf '%s\n' \
  'WHENEVER SQLERROR EXIT 1;' \
  'WHENEVER OSERROR EXIT 1;' \
  'SET ECHO OFF FEEDBACK OFF HEADING OFF PAGESIZE 0 TERMOUT ON VERIFY OFF' \
  'SELECT 1 FROM DUAL;' \
  'EXIT SUCCESS' > "$TMP_QUERY_FILE"; then
  echo "[ERROR]: Failed to prepare Oracle connection check query." >&2
  exit 1
fi

echo "[INFO]: Testing Oracle connection..."
conn_status=0
conn_output=$(sqlplus -s -L "$ORACLE_CONN" "@$TMP_QUERY_FILE" < /dev/null 2>&1) || conn_status=$?
rm -f "$TMP_QUERY_FILE"
if [ "$conn_status" -ne 0 ]; then
  echo "[ERROR]: Oracle connection check failed (exit code $conn_status)." >&2
  if [ -n "$conn_output" ]; then
    printf '%s\n' "$conn_output" | tail -n 20 >&2
  fi
  exit 1
fi

mkdir -p "$OUTPUT_DIR"

succeeded_count=0
failed_count=0
succeeded_csvs=()

# Run each SQL query and export result to CSV file
for sql_file in "${DISCOVERY_SQLS[@]}"; do
  file_path="$DISCOVERY_SQL_DIR/$sql_file"
  base_name=$(basename "$file_path" .sql)
  output_csv="$OUTPUT_DIR/$base_name.csv"

  rm -f "$output_csv"

  if [ -f "$file_path" ]; then
    echo "[INFO]: Executing $base_name.sql"

    # Replace JDBC variable placeholder '?' with SQL*Plus substitution
    if ! sed 's/?/\&1/' "$file_path" > "$TMP_QUERY_FILE"; then
      echo "[ERROR]: Failed to prepare SQL query '$file_path'." >&2
      failed_count=$((failed_count + 1))
      continue
    fi

    # Show spinner
    show_spinner &
    SPINNER_PID=$!

    # Run SQL*Plus (-L attempts logon once so invalid credentials fail immediately)
    sqlplus -s -L "$ORACLE_CONN" "@$EXPORT_SCRIPT" "$TMP_QUERY_FILE" "$output_csv" "$DURATION_DAYS" < /dev/null
    sqlplus_status=$?
    stop_spinner "$SPINNER_PID"
    SPINNER_PID=""

    if [ "$sqlplus_status" -ne 0 ]; then
      echo "[ERROR]: $base_name extraction failed (exit code $sqlplus_status)." >&2
      if [ -s "$output_csv" ]; then
        tail -n 20 "$output_csv" >&2
      fi
      rm -f "$output_csv"
      failed_count=$((failed_count + 1))
    else
      echo "[SUCCESS]: $base_name.sql extraction ran without errors."
      succeeded_csvs+=("$output_csv")
      succeeded_count=$((succeeded_count + 1))
    fi
  else
    echo "[ERROR]: The file '$file_path' does not exist." >&2
    failed_count=$((failed_count + 1))
  fi
done

if [ "$succeeded_count" -eq 0 ]; then
  echo "[ERROR]: All $failed_count extraction(s) failed; skipping '$ZIP_FILE' creation." >&2
  rm -f "$OUTPUT_DIR/compilerworks-metadata.yaml" "$ZIP_FILE"
  exit 1
fi

# Generate zip metadata files that are required by BigQuery Migration Assessment
timestamp_ms=$(date +%s%3N 2>/dev/null || true)
if ! [[ "$timestamp_ms" =~ ^[0-9]+$ ]]; then
  timestamp_ms="$(date +%s)000"
fi

cat > "$OUTPUT_DIR/compilerworks-metadata.yaml" << EOL
format: "oracle_assessment_tco.zip"
timestamp: $timestamp_ms
product:
  arguments: "ConnectorArguments{connector=oracle-stats, assessment=true}"
EOL

# Build final ZIP artifact that can be used with BigQuery Migration Assessment.
# On partial failure we still package the succeeded CSVs so optional/AWR permission
# failures do not discard usable extracts, while exiting non-zero below.
rm -f "$ZIP_FILE"
if ! zip -j "$ZIP_FILE" "${succeeded_csvs[@]}" "$OUTPUT_DIR/compilerworks-metadata.yaml"; then
  echo "[ERROR]: Failed to create '$ZIP_FILE'." >&2
  exit 1
fi

if [ "$failed_count" -ne 0 ]; then
  echo "[ERROR]: $failed_count of $((succeeded_count + failed_count)) extraction(s) failed; partial results written to '$ZIP_FILE'." >&2
  exit 1
fi
