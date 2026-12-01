#!/bin/bash
set -euo pipefail

export ORACLE_SID="${ORACLE_SID:-XE}"
mkdir -p /opt/oracle/oradata/recovery_area

mode="$(printf 'SET HEADING OFF FEEDBACK OFF PAGESIZE 0\nSELECT LOG_MODE FROM V$DATABASE;\nEXIT\n' | sqlplus -s / as sysdba | tr -d '[:space:]')"
if [[ "$mode" != "ARCHIVELOG" ]]; then
  sqlplus -s / as sysdba <<'SQL'
WHENEVER SQLERROR EXIT SQL.SQLCODE
ALTER SYSTEM SET db_recovery_file_dest_size = 10G SCOPE=SPFILE;
ALTER SYSTEM SET db_recovery_file_dest = '/opt/oracle/oradata/recovery_area' SCOPE=SPFILE;
SHUTDOWN IMMEDIATE;
STARTUP MOUNT;
ALTER DATABASE ARCHIVELOG;
ALTER DATABASE OPEN;
ALTER PLUGGABLE DATABASE ALL OPEN;
EXIT
SQL
fi
