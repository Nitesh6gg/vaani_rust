#!/usr/bin/env bash
# Load-tests one spike: N concurrent long G.711 calls from SIPp, then reports the spike's steady-state
# CPU per call and RSS (from its own "stats" lines, printed every 5 s).
# Usage: ./run.sh <spike-binary> <calls> [hold_ms=ramp+70s] [cps=20]
set -euo pipefail
bin=$1; n=$2; cps=${4:-20}; hold=${3:-$(( (n / cps + 70) * 1000 ))}
here=$(cd "$(dirname "$0")" && pwd)
log=$(mktemp)
"$bin" 5060 >"$log" 2>&1 &
spid=$!
trap 'kill $spid 2>/dev/null || true' EXIT
sleep 1
cd "$here/sipp"
# One SIPp instance runs out of RTP ports at ~100 calls ("Could not bind port for RTP streaming"), so
# split the load over instances of <= 90 calls, each with its own SIP port and RTP port range.
ppids=(); left=$n; i=0
while (( left > 0 )); do
  k=$(( left < 90 ? left : 90 )); r=$(( (cps * k + n - 1) / n )); (( r < 1 )) && r=1
  sipp 127.0.0.1:5060 -sf uac_pcma.xml -m "$k" -l "$k" -r "$r" -d "$hold" -i 127.0.0.1 -p $(( 5100 + i )) \
    -min_rtp_port $(( 42000 + i * 400 )) -max_rtp_port $(( 42399 + i * 400 )) -rtp_threadtasks 50 -nostdin >/dev/null 2>&1 &
  ppids+=($!); left=$(( left - k )); i=$(( i + 1 ))
done
ramp=$(( n / cps + 5 ))
sleep "$ramp"; sleep 15                                     # ramp up, settle
grep '^stats' "$log" | tail -1 > /dev/null
sleep 30                                                    # measure window: 6 stats lines
steady=$(grep '^stats' "$log" | tail -6)
echo "$steady" | awk -v n="$n" -v bin="$(basename "$bin")" '
  { for (i=1;i<=NF;i++){ split($i,kv,"="); v[kv[1]]=kv[2] } c+=v["cores"]; a+=v["active"]; k++; r=v["rss_mb"]; d=v["rx_dropped"]; l=v["late_ticks"]; rx=v["rx"]; tx=v["tx"] }
  END { printf "%s calls=%d active_avg=%.0f cores=%.3f core_per_call=%.5f rss_mb=%s rx=%s tx=%s rx_dropped=%s late_ticks=%s\n", bin, n, a/k, c/k, (c/k)/(a/k), r, rx, tx, d, l }'
kill "${ppids[@]}" 2>/dev/null || true
wait "${ppids[@]}" 2>/dev/null || true
