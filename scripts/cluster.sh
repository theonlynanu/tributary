#!/usr/bin/env bash
#
# Start, stop and inspect the brokers of a Tributary cluster config.
#
#   scripts/cluster.sh start   CONFIG [ID...]   start brokers that aren't running
#   scripts/cluster.sh stop    CONFIG [ID...]   SIGTERM: clean shutdown
#   scripts/cluster.sh kill    CONFIG [ID...]   SIGKILL: a simulated crash
#   scripts/cluster.sh status  CONFIG           running? listening? per broker
#   scripts/cluster.sh collect CONFIG DIR       copy every broker's logs into DIR
#   scripts/cluster.sh clean   CONFIG           kill everything, delete data and logs
#
# With no IDs, a command applies to every broker in CONFIG.
#
# Each broker runs on the host its "broker" line names: directly if that is
# this machine, otherwise over ssh. That needs passwordless ssh, and the
# repository at the same path on every host (true for the Khoury home
# directory, which every machine shares). Build once, anywhere.
#
# On each host, logs go to /tmp/$USER/tributary-logs/:
#   broker-<id>.log   JSON events (--log)
#   broker-<id>.out   anything the broker printed
#
# Exit status: 0 on success, 1 if any broker failed, 2 on bad usage.

set -u

usage() {
    sed -n '3,13p' "$0" | sed 's/^# \{0,1\}//'
    exit 2
}

[ $# -ge 2 ] || usage
COMMAND=$1
shift

cd "$(dirname "$0")/.." || exit 2
REPO=$(pwd)

if [ ! -f "$1" ]; then
    echo "cluster.sh: no config file $1" >&2
    exit 2
fi
# Always the same spelling, relative to the repository, so "stop" finds
# what "start" started however the path was typed.
CONFIG=$(realpath --relative-to="$REPO" "$1")
shift

LOGDIR=/tmp/$USER/tributary-logs
BROKER_BIN=./build/bin/broker
# -n: don't read standard input. Without it, ssh passes whatever is on
# its standard input to the remote command, and inside a
# "while read ...; done < list" loop that is the rest of the list: the
# first ssh swallows every remaining line, and the loop ends after one
# broker.
# BatchMode: fail instead of prompting for a password. accept-new: trust a
# host the first time it's seen (recording its key in ~/.ssh/known_hosts),
# but still refuse one whose key has changed since. Without it, ssh to a
# host you've never logged into fails with "Host key verification failed".
SSH=(ssh -n -o BatchMode=yes -o ConnectTimeout=5 -o StrictHostKeyChecking=accept-new)

# "id host port" for each broker line. `#` starts a comment.
mapfile -t BROKERS < <(sed 's/#.*//' "$CONFIG" | awk '$1 == "broker" { print $2, $3, $4 }')
if [ ${#BROKERS[@]} -eq 0 ]; then
    echo "cluster.sh: no brokers in $CONFIG" >&2
    exit 2
fi

is_local() {
    case "$1" in
        localhost | 127.0.0.1 | "$(hostname)" | "$(hostname -s)" | "$(hostname -f)") return 0 ;;
    esac
    return 1
}

# Runs a shell command on a host: here, or over ssh.
run_on() {
    local host=$1
    shift
    if is_local "$host"; then
        bash -c "$*"
    else
        "${SSH[@]}" "$host" "$*"
    fi
}

# The pattern pgrep/pkill use to find one broker. --log always follows
# --id, so "--id 1 --log" can't match broker 11. The [b] matters: pgrep -f
# matches whole command lines, including that of the shell running pgrep,
# whose command line contains this pattern. As a regex, "[b]roker" matches
# "broker" but not the text "[b]roker", so that shell never matches itself.
pattern() { echo "bin/[b]roker --config $CONFIG --id $1 --log"; }

is_running() { run_on "$1" "pgrep -u $USER -f '$(pattern "$2")' > /dev/null"; }

is_listening() { timeout 1 bash -c "exec 3<> /dev/tcp/$1/$2" 2> /dev/null; }

# The brokers selected by the IDs given (all if none).
selected() {
    local line id
    for line in "${BROKERS[@]}"; do
        id=${line%% *}
        if [ $# -eq 0 ]; then
            echo "$line"
        else
            local want
            for want in "$@"; do [ "$want" = "$id" ] && echo "$line"; done
        fi
    done
}

start() {
    local status=0 started=() id host port
    while read -r id host port; do
        if is_running "$host" "$id"; then
            echo "broker $id ($host:$port) already running"
            continue
        fi
        # Only the broker goes in the background ("a && b && c &" would
        # background a whole subshell that waits for the broker), and all
        # three of its standard streams are redirected, so ssh returns at
        # once instead of waiting for the broker to close them.
        run_on "$host" "mkdir -p $LOGDIR; cd '$REPO' || exit 1; \
            nohup $BROKER_BIN --config '$CONFIG' --id $id --log $LOGDIR/broker-$id.log \
            >> $LOGDIR/broker-$id.out 2>&1 < /dev/null &"
        started+=("$id $host $port")
    done < <(selected "$@")

    # Wait for each new broker to accept connections.
    local line
    for line in "${started[@]+"${started[@]}"}"; do
        read -r id host port <<< "$line"
        local up=0
        for _ in $(seq 50); do
            if is_listening "$host" "$port"; then up=1; break; fi
            sleep 0.2
        done
        if [ $up -eq 1 ]; then
            echo "broker $id ($host:$port) started"
        else
            echo "broker $id ($host:$port) FAILED to start; last output:" >&2
            run_on "$host" "tail -5 $LOGDIR/broker-$id.out" >&2
            status=1
        fi
    done
    return $status
}

# stop SIGNAL [ID...]: signal the brokers, then wait for them to exit.
signal_brokers() {
    local sig=$1 status=0 id host port
    shift
    while read -r id host port; do
        if ! is_running "$host" "$id"; then
            echo "broker $id ($host:$port) not running"
            continue
        fi
        run_on "$host" "pkill -$sig -u $USER -f '$(pattern "$id")'"
        local gone=0
        for _ in $(seq 50); do
            if ! is_running "$host" "$id"; then gone=1; break; fi
            sleep 0.2
        done
        if [ $gone -eq 1 ]; then
            echo "broker $id ($host:$port) $([ "$sig" = KILL ] && echo killed || echo stopped)"
        else
            echo "broker $id ($host:$port) still running after SIG$sig" >&2
            status=1
        fi
    done < <(selected "$@")
    return $status
}

status() {
    local id host port running listening
    while read -r id host port; do
        running=no
        listening=no
        is_running "$host" "$id" && running=yes
        is_listening "$host" "$port" && listening=yes
        echo "broker $id  $host:$port  running=$running  listening=$listening"
    done < <(selected)
}

collect() {
    [ $# -eq 1 ] || usage
    local dir=$1 id host port
    mkdir -p "$dir"
    while read -r id host port; do
        for ext in log out; do
            run_on "$host" "cat $LOGDIR/broker-$id.$ext 2> /dev/null" > "$dir/broker-$id.$ext"
        done
        echo "broker $id: $(wc -l < "$dir/broker-$id.log") log lines -> $dir/broker-$id.log"
    done < <(selected)
}

clean() {
    # data_dir with ${USER} filled in. Refuse anything outside /tmp: this
    # deletes it on every host.
    local data
    data=$(sed 's/#.*//' "$CONFIG" | awk '$1 == "data_dir" { print $2 }' | sed "s/\${USER}/$USER/g")
    case "$data" in
        /tmp/?*) ;;
        *)
            echo "cluster.sh: refusing to delete data_dir '$data' (not under /tmp)" >&2
            return 1
            ;;
    esac
    signal_brokers KILL > /dev/null
    local hosts
    hosts=$(for line in "${BROKERS[@]}"; do echo "${line#* }" | cut -d' ' -f1; done | sort -u)
    for host in $hosts; do
        run_on "$host" "rm -rf '$data' $LOGDIR"
        echo "$host: removed $data and $LOGDIR"
    done
}

# Before doing anything, make sure every remote host answers over ssh, so a
# problem is reported once, clearly, instead of as a broker that "failed".
check_hosts() {
    local hosts host bad=0 out
    hosts=$(for line in "${BROKERS[@]}"; do echo "${line#* }" | cut -d' ' -f1; done | sort -u)
    for host in $hosts; do
        is_local "$host" && continue
        if ! out=$("${SSH[@]}" "$host" true 2>&1); then
            echo "cluster.sh: cannot run commands on $host over ssh: ${out:-no output}" >&2
            bad=1
        fi
    done
    if [ $bad -eq 1 ]; then
        echo "cluster.sh: check with: ssh <host> true   (it must not ask for anything)" >&2
        exit 1
    fi
}

case "$COMMAND" in
    start | stop | kill | status | collect | clean) check_hosts ;;
esac

case "$COMMAND" in
    start) start "$@" ;;
    stop) signal_brokers TERM "$@" ;;
    kill) signal_brokers KILL "$@" ;;
    status) status ;;
    collect) collect "$@" ;;
    clean) clean ;;
    *) usage ;;
esac
