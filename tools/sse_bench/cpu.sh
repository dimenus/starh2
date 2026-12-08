# Sourced by run.sh / mixed.sh.
#
# cpu_seconds PID prints the user + system CPU seconds the process has used,
# with two decimals.
#
# Linux reads /proc/PID/stat, in clock ticks (10 ms at CLK_TCK=100): procps
# `ps -o time=` prints whole seconds only, so a server that used less than a
# second read as 0.00. The comm field can hold spaces, so the fields are
# counted after its closing ") ": utime and stime are fields 14 and 15 of the
# file, $12 and $13 here. macOS has no /proc, and its `ps -o time=` prints
# hundredths ([HH:]MM:SS.hh).
cpu_seconds() {
  if [ -r "/proc/$1/stat" ]; then
    sed 's/^.*) //' "/proc/$1/stat" | awk -v tck="$(getconf CLK_TCK)" '{ printf "%.2f", ($12 + $13) / tck }'
    return
  fi
  ps -o time= -p "$1" | awk '{
    gsub(/[[:space:]]/, "", $0)
    fraction_parts = split($0, fraction, ".")
    clock_parts = split(fraction[1], clock, ":")
    total = 0
    for (i = 1; i <= clock_parts; i++) total = (total * 60) + clock[i]
    if (fraction_parts > 1) total += ("0." fraction[2])
    printf "%.2f", total
  }'
}

# softirq_ticks prints the machine-wide softirq counter from /proc/stat, in
# clock ticks, or nothing where there is no /proc/stat (macOS).
#
# Why the harness reads it: on a kernel built with CONFIG_IRQ_TIME_ACCOUNTING
# (nachos is), time spent in softirq is charged to no process, so
# cpu_seconds above never sees it. On loopback, delivering and acknowledging
# each TCP segment runs there. A server that sends one segment per event
# therefore costs the machine more than its own CPU line says. The counter is
# machine-wide, so anything else
# running adds to it: read each arm against the idle window the harness
# measures first, and against the other arms in the same round.
softirq_ticks() {
  [ -r /proc/stat ] || return 0
  awk '/^cpu / { print $8 }' /proc/stat
}

# softirq_used BEFORE AFTER prints the seconds between two softirq_ticks
# readings, with two decimals, or "n/a" when either is empty.
softirq_used() {
  if [ -z "$1" ] || [ -z "$2" ]; then
    echo n/a
    return
  fi
  awk -v a="$1" -v b="$2" -v tck="$(getconf CLK_TCK)" 'BEGIN { printf "%.2f", (b - a) / tck }'
}

# softirq_idle_line SECONDS: sleep that long with nothing driven and print the
# base-rate line for the softirq numbers that follow.
softirq_idle_line() {
  if [ ! -r /proc/stat ]; then
    echo "== softirq: not measured on $(uname -s) (no /proc/stat); the server CPU lines are the whole cost the harness sees"
    return
  fi
  idle_before=$(softirq_ticks)
  sleep "$1"
  idle_after=$(softirq_ticks)
  echo "== idle softirq over ${1}s, nothing driven: $(softirq_used "$idle_before" "$idle_after")s (machine-wide; the base rate for each arm's softirq line)"
}
