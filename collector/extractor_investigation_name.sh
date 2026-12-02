#!/usr/bin/env bash
set -uo pipefail

# --- Database Configuration ---
DB_HOST="10.250.3.15"
DB_PORT="5432"
DB_NAME="volcano"
DB_USER="logstash_ro"
export PGPASSWORD="YOUR_POSTGRES_PASSWORD_HERE"  

# --- Storage & Path Settings ---
OUT_DIR="/var/log/volcano_artifacts/incoming"
STATE_FILE="/var/lib/volcano_exporter/processed_analyses.txt"
INITIAL_MARKER="/var/lib/volcano_exporter/.initial_sync_done"

# --- Scheduling & Throttling Settings ---
POLL_INTERVAL=60       # Interval between polling cycles (seconds)
LOOKBACK_DAYS=3        # Rolling window for ongoing execution
ANALYSIS_SLEEP=2       # Cool-down between analyses to pace disk write IOPS

mkdir -p "$OUT_DIR" "$(dirname "$STATE_FILE")"
chmod 0770 "$OUT_DIR"
touch "$STATE_FILE"

# Clean up any leftover .tmp files from an interrupted run
rm -f "${OUT_DIR}"/*.tmp

RUNNING=1
trap 'RUNNING=0; echo "[*] Termination received. Exiting daemon loop...";' SIGINT SIGTERM

echo "[*] Volcano File Exporter started. Watching for completed analyses..."

while [ "$RUNNING" -eq 1 ]; do

  if [ ! -f "$INITIAL_MARKER" ]; then
    echo "[!] Initial run detected: Commencing full historical scan..."
    DATE_CLAUSE=""
  else
    DATE_CLAUSE="AND a.date_analyzed >= (NOW() - INTERVAL '${LOOKBACK_DAYS} days')"
  fi

  declare -A PROCESSED_MAP=()
  while IFS= read -r line; do
    [ -n "$line" ] && PROCESSED_MAP["$line"]=1
  done < "$STATE_FILE"

  # Single pass: fetch full row_to_json for both analyses (a) and investigations (i)
  ANALYSES_LIST=$(psql -w -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" -X -At -F $'\t' -c "
    SELECT 
      a.id,
      row_to_json(a)::text,
      COALESCE(row_to_json(i), '{}'::json)::text
    FROM investigations.analyses a
    LEFT JOIN investigations.investigations i
      ON i.id = a.investigation_id
    WHERE a.status = 'complete' 
      AND a.pending_delete = false 
      AND COALESCE(i.pending_delete, false) = false
      ${DATE_CLAUSE}
    ORDER BY a.date_analyzed ASC;
  ")

  if [ -n "$ANALYSES_LIST" ]; then
    while IFS=$'\t' read -r AID ANA_META_JSON INV_META_JSON; do
      [ "$RUNNING" -eq 0 ] && break
      [ -z "$AID" ] && continue

      # Fast O(1) memory check
      if [[ -v "PROCESSED_MAP[$AID]" ]]; then
        continue
      fi

      echo "[+] Processing Analysis ID: $AID"
      TMP_FILE="${OUT_DIR}/${AID}.ndjson.tmp"
      ERR_FILE="${OUT_DIR}/${AID}.err.tmp"
      FINAL_FILE="${OUT_DIR}/${AID}.ndjson"

      psql -w -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" -X -At \
        -v ON_ERROR_STOP=1 \
        -v aid="$AID" \
        -v ana_meta="$ANA_META_JSON" \
        -v inv_meta="$INV_META_JSON" <<'SQL' > "$TMP_FILE" 2> "$ERR_FILE"
WITH meta AS MATERIALIZED (
  SELECT 
    :'ana_meta'::json AS ana_obj,
    :'inv_meta'::json AS inv_obj
)
SELECT json_build_object(
  'analysis_id', :'aid',
  'source_table', f.table_name,
  'artifact', f.artifact_data::json,
  'investigation', meta.inv_obj,
  'analysis', meta.ana_obj
)::text
FROM artifacts.get_all_analyses_artifacts(:'aid'::uuid) f
CROSS JOIN meta;
SQL

      EXIT_CODE=$?

      if [ $EXIT_CODE -eq 0 ] && [ -s "$TMP_FILE" ]; then
        rm -f "$ERR_FILE"
        chmod 0640 "$TMP_FILE"
        chown logstash:logstash-svc "$TMP_FILE"
        mv "$TMP_FILE" "$FINAL_FILE"
        
        echo "$AID" >> "$STATE_FILE"
        PROCESSED_MAP["$AID"]=1
        echo "[✓] Successfully exported $AID to $FINAL_FILE"
        sleep "$ANALYSIS_SLEEP"
      elif [ $EXIT_CODE -eq 0 ] && [ ! -s "$TMP_FILE" ]; then
        rm -f "$TMP_FILE" "$ERR_FILE"
        echo "$AID" >> "$STATE_FILE"
        PROCESSED_MAP["$AID"]=1
        echo "[~] Analysis $AID completed with 0 artifacts. Marked done."
      else
        echo "[-] Error querying DB for analysis $AID: $(cat "$ERR_FILE" 2>/dev/null)" >&2
        rm -f "$TMP_FILE" "$ERR_FILE"
      fi
    done <<< "$ANALYSES_LIST"
  fi

  unset PROCESSED_MAP

  if [ ! -f "$INITIAL_MARKER" ]; then
    touch "$INITIAL_MARKER"
    echo "[✓] Full initial backfill pass complete. Switching to ${LOOKBACK_DAYS}-day rolling window."
  fi

  # Wait before next poll interval
  SLEPT=0
  while [ "$SLEPT" -lt "$POLL_INTERVAL" ] && [ "$RUNNING" -eq 1 ]; do
    sleep 1
    ((SLEPT++))
  done

done

echo "[*] Volcano File Exporter cleanly stopped."
