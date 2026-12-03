#!/usr/bin/env bash
#
# Start, stop and inspect the controller and brokers of a Tributary cluster
# config.
#
#   scripts/cluster.sh start   CONFIG [ID...]   start nodes that aren't running
#   scripts/cluster.sh stop    CONFIG [ID...]   SIGTERM: clean shutdown
#   scripts/cluster.sh kill    CONFIG [ID...]   SIGKILL: a simulated crash
#                                               (stop/kill print "at <us>": when
#                                               the signal was sent, on that host)
#   scripts/cluster.sh status  CONFIG           running? listening? per node
#   scripts/cluster.sh collect CONFIG DIR       copy every node's logs into DIR
#   scripts/cluster.sh clean   CONFIG           kill everything, delete data and logs
#
# An ID is a broker id, or "c" for the controller. With no IDs, a command
# applies to every node, controller first (so a whole-cluster stop doesn't
# leave the controller watching the brokers go and electing new leaders).
#
# Each node runs on the host its "controller" or "broker" line names:
# directly if that is this machine, otherwise over ssh. That needs
# passwordless ssh, and the repository at the same path on every host (true
# for the Khoury home directory, which every machine shares). Build once,
# anywhere.
#
# On each host, logs go to /tmp/$USER/tributary-logs/:
#   broker-<id>.log, controller.log   JSON events (--log)
#   broker-<id>.out, controller.out   anything the program printed
#
# Exit status: 0 on success, 1 if any node failed, 2 on bad usage.

set -u

usage() {
    sed -n '3,17p' "$0" | sed 's/^# \{0,1\}//'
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
BIN=./build/bin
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

# "name host port" for each node: "c" for the controller, then each broker
# id. `#` starts a comment.
mapfile -t NODES < <(sed 's/#.*//' "$CONFIG" | awk '
    $1 == "controller" { print "c", $2, $3 }
    $1 == "broker"     { brokers[++n] = $2 " " $3 " " $4 }
    END                { for (i = 1; i <= n; i++) print brokers[i] }')
if [ ${#NODES[@]} -lt 2 ]; then
    echo "cluster.sh: $CONFIG needs a controller line and at least one broker" >&2
    exit 2
fi

label() { if [ "$1" = c ]; then echo controller; else echo "broker $1"; fi; }
logname() { if [ "$1" = c ]; then echo controller; else echo "broker-$1"; fi; }

# The command that runs a node, logging to its files in $LOGDIR.
launch() {
    if [ "$1" = c ]; then
        echo "$BIN/controller --config '$CONFIG' --log $LOGDIR/controller.log"
    else
        echo "$BIN/broker --config '$CONFIG' --id $1 --log $LOGDIR/broker-$1.log"
    fi
}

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

# The pattern pgrep/pkill use to find one node. For a broker, --log always
# follows --id, so "--id 1 --log" can't match broker 11. The [b] and [c]
# matter: pgrep -f matches whole command lines, including that of the shell
# running pgrep, whose command line contains this pattern. As a regex,
# "[b]roker" matches "broker" but not the text "[b]roker", so that shell
# never matches itself.
pattern() {
    if [ "$1" = c ]; then
        echo "bin/[c]ontroller --config $CONFIG --log"
    else
        echo "bin/[b]roker --config $CONFIG --id $1 --log"
    fi
}

is_running() { run_on "$1" "pgrep -u $USER -f '$(pattern "$2")' > /dev/null"; }

is_listening() { timeout 1 bash -c "exec 3<> /dev/tcp/$1/$2" 2> /dev/null; }

# The nodes selected by the IDs given (all if none), in NODES order.
selected() {
    local line name want
    for line in "${NODES[@]}"; do
        name=${line%% *}
        if [ $# -eq 0 ]; then
            echo "$line"
        else
            for want in "$@"; do
                [ "$want" = controller ] && want=c
                [ "$want" = "$name" ] && echo "$line"
            done
        fi
    done
}

all_hosts() { for line in "${NODES[@]}"; do echo "$line" | cut -d' ' -f2; done | sort -u; }

start() {
    local status=0 started=() name host port
    while read -r name host port; do
        if is_running "$host" "$name"; then
            echo "$(label "$name") ($host:$port) already running"
            continue
        fi
        # Only the program goes in the background ("a && b && c &" would
        # background a whole subshell that waits for it), and all three of
        # its standard streams are redirected, so ssh returns at once
        # instead of waiting for the program to close them.
        run_on "$host" "mkdir -p $LOGDIR; cd '$REPO' || exit 1; \
            nohup $(launch "$name") >> $LOGDIR/$(logname "$name").out 2>&1 < /dev/null &"
        started+=("$name $host $port")
    done < <(selected "$@")

    # Wait for each new node to accept connections.
    local line
    for line in "${started[@]+"${started[@]}"}"; do
        read -r name host port <<< "$line"
        local up=0
        for _ in $(seq 50); do
            if is_listening "$host" "$port"; then up=1; break; fi
            sleep 0.2
        done
        if [ $up -eq 1 ]; then
            echo "$(label "$name") ($host:$port) started"
        else
            echo "$(label "$name") ($host:$port) FAILED to start; last output:" >&2
            run_on "$host" "tail -5 $LOGDIR/$(logname "$name").out" >&2
            status=1
        fi
    done
    return $status
}

# signal_nodes SIGNAL [ID...]: signal the nodes, then wait for them to exit.
#
# Each line ends "at <us>": the moment the signal was sent, in wall-clock
# microseconds (the clock of the nodes' "ts_us" log field), read on the
# node's own host just before pkill, in the same command. Timing a failover
# from there leaves out the ssh round trips this script makes before and
# after (about 0.5 to 1 s on Khoury), which a time taken here would include.
# Grab it with:  K=$(scripts/cluster.sh kill CONFIG 1 | awk '{print $NF}')
signal_nodes() {
    local sig=$1 status=0 name host port at
    shift
    while read -r name host port; do
        if ! is_running "$host" "$name"; then
            echo "$(label "$name") ($host:$port) not running"
            continue
        fi
        # Prints the time only if pkill found the process.
        at=$(run_on "$host" "t=\$(date +%s%6N); pkill -$sig -u $USER -f '$(pattern "$name")' && echo \$t")
        local gone=0
        for _ in $(seq 50); do
            if ! is_running "$host" "$name"; then gone=1; break; fi
            sleep 0.2
        done
        # %N is GNU date; elsewhere (macOS) leave the time out.
        case "$at" in '' | *[!0-9]*) at="" ;; *) at=" at $at" ;; esac
        if [ $gone -eq 1 ]; then
            echo "$(label "$name") ($host:$port) $([ "$sig" = KILL ] && echo killed || echo stopped)$at"
        else
            echo "$(label "$name") ($host:$port) still running after SIG$sig" >&2
            status=1
        fi
    done < <(selected "$@")
    return $status
}

status() {
    local name host port running listening
    while read -r name host port; do
        running=no
        listening=no
        is_running "$host" "$name" && running=yes
        is_listening "$host" "$port" && listening=yes
        printf "%-10s  %s:%s  running=%s  listening=%s\n" "$(label "$name")" "$host" "$port" \
            "$running" "$listening"
    done < <(selected)
}

collect() {
    [ $# -eq 1 ] || usage
    local dir=$1 name host port base
    mkdir -p "$dir"
    while read -r name host port; do
        base=$(logname "$name")
        for ext in log out; do
            run_on "$host" "cat $LOGDIR/$base.$ext 2> /dev/null" > "$dir/$base.$ext"
        done
        echo "$(label "$name"): $(wc -l < "$dir/$base.log") log lines -> $dir/$base.log"
    done < <(selected)
}

clean() {
    # data_dir with ${USER} filled in. Refuse anything outside /tmp: this
    # deletes it on every host.
    local data host
    data=$(sed 's/#.*//' "$CONFIG" | awk '$1 == "data_dir" { print $2 }' | sed "s/\${USER}/$USER/g")
    case "$data" in
        /tmp/?*) ;;
        *)
            echo "cluster.sh: refusing to delete data_dir '$data' (not under /tmp)" >&2
            return 1
            ;;
    esac
    signal_nodes KILL > /dev/null
    for host in $(all_hosts); do
        run_on "$host" "rm -rf '$data' $LOGDIR"
        echo "$host: removed $data and $LOGDIR"
    done
}

# Before doing anything, make sure every remote host answers over ssh, so a
# problem is reported once, clearly, instead of as a broker that "failed".
check_hosts() {
    local host bad=0 out
    for host in $(all_hosts); do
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
    stop) signal_nodes TERM "$@" ;;
    kill) signal_nodes KILL "$@" ;;
    status) status ;;
    collect) collect "$@" ;;
    clean) clean ;;
    *) usage ;;
esac
