#!/bin/sh
# Gives the publisher and the subscribers processors of their own: sudo ./cpus.sh 0-1 2-3
# This uses cpusets (cgroup v1), because MsQuic chooses the processors of its threads itself, which overrides taskset.
set -e
for side in publisher subscriber; do
    group=/sys/fs/cgroup/cpuset/moqt-bench-$side
    mkdir -p "$group"
    cat /sys/fs/cgroup/cpuset/cpuset.mems >"$group/cpuset.mems"
    echo "$1" >"$group/cpuset.cpus"
    chmod a+w "$group/cgroup.procs"
    shift
done
