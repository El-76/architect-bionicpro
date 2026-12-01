#!/bin/bash
set -euo pipefail

export ORACLE_SID="${ORACLE_SID:-XE}"
result="$(printf '%s\n' \
  'SET HEADING OFF FEEDBACK OFF PAGESIZE 0 VERIFY OFF ECHO OFF' \
  'WHENEVER SQLERROR EXIT SQL.SQLCODE' \
  'ALTER SESSION SET CONTAINER = XEPDB1;' \
  "SELECT CASE WHEN (SELECT log_mode FROM v\$database) = 'ARCHIVELOG'" \
  " AND (SELECT supplemental_log_data_min FROM v\$database) = 'YES'" \
  " AND EXISTS (SELECT 1 FROM dba_users WHERE username = 'C##DBZUSER')" \
  " AND EXISTS (SELECT 1 FROM dba_tables WHERE owner = 'CRM' AND table_name = 'PATIENTS')" \
  " AND EXISTS (SELECT 1 FROM dba_tables WHERE owner = 'CRM' AND table_name = 'PROSTHESES')" \
  " AND EXISTS (SELECT 1 FROM dba_tables WHERE owner = 'CRM' AND table_name = 'DEBEZIUM_HEARTBEAT')" \
  " AND EXISTS (SELECT 1 FROM all_log_groups WHERE owner = 'CRM' AND table_name = 'PATIENTS' AND log_group_type = 'ALL COLUMN LOGGING')" \
  " AND EXISTS (SELECT 1 FROM all_log_groups WHERE owner = 'CRM' AND table_name = 'PROSTHESES' AND log_group_type = 'ALL COLUMN LOGGING')" \
  " AND EXISTS (SELECT 1 FROM all_log_groups WHERE owner = 'CRM' AND table_name = 'DEBEZIUM_HEARTBEAT' AND log_group_type = 'ALL COLUMN LOGGING')" \
  " THEN 'READY' ELSE 'WAIT' END FROM dual;" \
  'EXIT' | sqlplus -s / as sysdba | tr -d '[:space:]')"
[[ "$result" == "READY" ]]
