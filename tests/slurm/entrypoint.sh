#!/bin/bash
set -euo pipefail

mkdir -p /etc/slurm /var/spool/slurmctld /var/spool/slurmd /var/log/slurm /run/munge
chown munge:munge /run/munge /var/log/munge /var/lib/munge
if [ ! -s /etc/munge/munge.key ]; then
    head -c 1024 /dev/urandom > /etc/munge/munge.key
fi
chown munge:munge /etc/munge/munge.key
chmod 600 /etc/munge/munge.key
runuser -u munge -- munged --force

cat > "$SLURM_CONF" <<EOF
ClusterName=slurmtui-test
SlurmctldHost=$(hostname)
SlurmUser=root
AuthType=auth/munge
StateSaveLocation=/var/spool/slurmctld
SlurmdSpoolDir=/var/spool/slurmd
SlurmctldLogFile=/var/log/slurm/slurmctld.log
SlurmdLogFile=/var/log/slurm/slurmd.log
SlurmctldPidFile=/run/slurmctld.pid
SlurmdPidFile=/run/slurmd.pid
ProctrackType=proctrack/linuxproc
TaskPlugin=task/none
JobAcctGatherType=jobacct_gather/none
SelectType=select/cons_tres
SelectTypeParameters=CR_CPU
SchedulerType=sched/backfill
ReturnToService=2
MinJobAge=2
$(slurmd -C | head -n 1)
PartitionName=test Nodes=$(hostname) Default=YES MaxTime=00:10:00 State=UP
EOF

# 22.05/23.x have no "disabled" option. Their v1 plugin does not touch cgroups when
# task/proctrack/accounting plugins are disabled. Newer versions can opt out.
case "$SLURM_TEST_VERSION" in
    21.08.*) ;;
    22.05.*|23.*) echo 'CgroupPlugin=cgroup/v1' > /etc/slurm/cgroup.conf ;;
    *) echo 'CgroupPlugin=disabled' > /etc/slurm/cgroup.conf ;;
esac

cleanup() {
    result=$?
    trap - EXIT
    if [ "$result" -ne 0 ]; then
        for logfile in /var/log/slurm/*; do
            echo "--- $logfile ---" >&2
            tail -n 100 "$logfile" >&2
        done
    fi
    # Keep accounting available until the controller has flushed its final data.
    for daemon_pid in "${slurmd_pid:-}" "${slurmctld_pid:-}" "${slurmdbd_pid:-}" "${mariadb_pid:-}"; do
        if [ -n "$daemon_pid" ]; then
            kill "$daemon_pid" 2>/dev/null || true
            wait "$daemon_pid" 2>/dev/null || true
        fi
    done
    exit "$result"
}
trap cleanup EXIT
trap 'exit 143' TERM
trap 'exit 130' INT

if [[ "$SLURM_TEST_VERSION" == 23.02.* ]]; then
    mkdir -p /run/mysqld
    chown mysql:mysql /run/mysqld
    mariadbd --user=mysql --skip-networking --socket=/run/mysqld/mysqld.sock &
    mariadb_pid=$!
    ready=false
    for attempt in $(seq 1 60); do
        if mariadb-admin ping --silent >/dev/null 2>&1; then
            ready=true
            break
        fi
        kill -0 "$mariadb_pid" || exit 1
        sleep 1
    done
    "$ready" || { echo 'MariaDB did not become ready' >&2; exit 1; }
    mariadb <<'SQL'
CREATE DATABASE slurm_acct_db;
CREATE USER 'slurm'@'localhost' IDENTIFIED BY 'slurmtui-test';
GRANT ALL ON slurm_acct_db.* TO 'slurm'@'localhost';
SQL
    cat > /etc/slurm/slurmdbd.conf <<EOF
AuthType=auth/munge
DbdHost=$(hostname)
SlurmUser=root
StorageType=accounting_storage/mysql
StorageHost=localhost
StorageLoc=slurm_acct_db
StorageUser=slurm
StoragePass=slurmtui-test
LogFile=/var/log/slurm/slurmdbd.log
PidFile=/run/slurmdbd.pid
EOF
    chmod 600 /etc/slurm/slurmdbd.conf
    cat >> "$SLURM_CONF" <<EOF
AccountingStorageType=accounting_storage/slurmdbd
AccountingStorageHost=localhost
EOF
    slurmdbd -D &
    slurmdbd_pid=$!
    ready=false
    for attempt in $(seq 1 60); do
        if sacctmgr -n show cluster >/dev/null 2>&1; then
            ready=true
            break
        fi
        kill -0 "$slurmdbd_pid" || exit 1
        sleep 1
    done
    "$ready" || { echo 'slurmdbd did not become ready' >&2; exit 1; }
    sacctmgr -i add cluster slurmtui-test
    sacctmgr -i add account test-account
    sacctmgr -i add user root account=test-account
fi

slurmctld -D &
slurmctld_pid=$!
slurmd -D &
slurmd_pid=$!

for attempt in $(seq 1 60); do
    if sinfo -h -o '%T' 2>/dev/null | grep -qx idle; then
        "$@"
        exit $?
    fi
    kill -0 "$slurmctld_pid" || exit 1
    kill -0 "$slurmd_pid" || exit 1
    sleep 1
done
echo 'Slurm node did not become ready in 60 seconds' >&2
exit 1
