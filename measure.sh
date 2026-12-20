#!/usr/bin/env bash
# measure.sh <image> <directory>: on the kind cluster of the current context, with etcd-druid in it, starts, restarts
# and scales etcds whose sidecar is <image>, and writes what happened to <directory>.
set -uo pipefail
IMAGE=$1 OUT=$2
NS=etcds
mkdir -p "$OUT"

say() { echo "$*" | tee -a "$OUT/result.txt"; }
k() { kubectl --context kind-ebr -n "$NS" "$@"; }
members() { k get pods -l app.kubernetes.io/name="$1" -o json; }
ctl() { k exec ctl -- etcdctl --command-timeout=5s --dial-timeout=3s "$@"; }

etcd() { # name members [free]: one pod per node, unless free, so that a pod can always go back to the node of its volume
  local spread="  schedulingConstraints:
    topologySpreadConstraints:
      - maxSkew: 1
        topologyKey: kubernetes.io/hostname
        whenUnsatisfiable: DoNotSchedule
        labelSelector:
          matchLabels:
            app.kubernetes.io/name: $1"
  [ "${3:-}" = free ] && spread=""
  k apply -f - <<YAML
apiVersion: druid.gardener.cloud/v1alpha1
kind: Etcd
metadata:
  name: $1
spec:
  replicas: $2
  labels:
    measured: $1
  etcd:
    quota: 1Gi
    resources:
      requests: {cpu: 50m, memory: 128Mi}
  backup:
    image: $IMAGE
${STORE:-}
    resources:
      requests: {cpu: 23m, memory: 128Mi}
  sharedConfig: {}
  storageCapacity: 1Gi
$spread
YAML
}

grown() { k patch etcd "$1" --type merge -p '{"spec":{"replicas":3}}'; }

ready() { # name members seconds
  local end=$((SECONDS + $3))
  while ((SECONDS < end)); do
    [ "$(members "$1" | jq '[.items[] | select(.metadata.deletionTimestamp == null) | select(any(.status.conditions[]?; .type == "Ready" and .status == "True"))] | length')" = "$2" ] && return 0
    sleep 1
  done
  say "  $1: not $2 members ready after $3 s"
  return 1
}

held() { # name: until the Lease of every member has a holder
  local end=$((SECONDS + 120))
  while ((SECONDS < end)); do
    [ "$(k get lease -o json | jq --arg e "$1" '[.items[] | select(.metadata.name | test("^" + $e + "-[0-9]+$")) | select(.spec.holderIdentity != null)] | length')" = 3 ] && return 0
    sleep 1
  done
  say "  $1: not every Lease has a holder after 120 s"
}

after() { # name epoch: the seconds from then until each member was ready
  members "$1" | jq -r --argjson t0 "$2" '[.items[] | (.status.conditions[]? | select(.type == "Ready" and .status == "True") | .lastTransitionTime | fromdate) - $t0] | sort | map(tostring) | join(", ")'
}

born() { k get etcd "$1" -o json | jq '.metadata.creationTimestamp | fromdate'; }

cluster() { # name: which cluster each member is in, and whether it has the key
  local n ids=""
  for n in 0 1 2; do
    local at=http://$1-$n.$1-peer.$NS.svc:2379 id voting mark
    id=$(ctl --endpoints="$at" endpoint status -w json 2>/dev/null | grep -o '"cluster_id":[0-9]*' | head -1 | cut -d: -f2)
    voting=$(ctl --endpoints="$at" member list -w json 2>/dev/null | jq '[.members[] | select(.isLearner != true)] | length')
    mark=$(ctl --endpoints="$at" get mark --consistency=s --print-value-only 2>/dev/null)
    say "    $1-$n: cluster ${id:-no answer}, ${voting:-?} voting members, mark [${mark}], restarts $(k get pod "$1-$n" -o json | jq -c '[.status.containerStatuses[]? | .restartCount]')"
    ids+="${id:-none}"$'\n'
  done
  say "  $1: $(printf '%s' "$ids" | sort -u | grep -c .) cluster(s)"
}

objects() { # name: when each Lease and pod was made, and when the pod was scheduled
  k get lease -o json | jq -r --arg e "$1" '.items[] | select(.metadata.name | test("^" + $e + "-[0-9]+$")) | "    lease \(.metadata.name) \(.metadata.creationTimestamp)"' | tee -a "$OUT/result.txt"
  members "$1" | jq -r '.items[] | "    pod \(.metadata.name) \(.metadata.creationTimestamp), scheduled \([.status.conditions[]? | select(.type == "PodScheduled" and .status == "True") | .lastTransitionTime] | first // "never")"' | tee -a "$OUT/result.txt"
}

kept() { # name step: the sidecars' logs
  local pod
  for pod in $(members "$1" | jq -r '.items[].metadata.name'); do
    k logs "$pod" -c backup-restore --timestamps >"$OUT/$2.$pod.log" 2>&1
    k logs "$pod" -c backup-restore --timestamps --previous >"$OUT/$2.$pod.previous.log" 2>/dev/null || rm -f "$OUT/$2.$pod.previous.log"
    k logs "$pod" -c etcd --timestamps >"$OUT/$2.$pod.etcd.log" 2>&1
  done
  k get etcd "$1" -o yaml >"$OUT/$2.etcd.yaml"
  members "$1" >"$OUT/$2.pods.json"
}

config() { # name step: how many members the config named that each member read first
  local n log sizes=""
  for n in 0 1 2; do
    log=$OUT/$2.$1-$n.previous.log
    [ -s "$log" ] || log=$OUT/$2.$1-$n.log
    sizes+=" $(grep -h -o 'cluster size from config file [^ ]* [0-9]*' "$log" | head -1 | grep -o '[0-9]*$')"
  done
  say "    members named by the config that members 0, 1 and 2 read:$sizes"
}

gone() { # name: the Etcd and, once its pods are gone, its volumes
  k delete etcd "$1" --wait=false >/dev/null
  k get pvc -o name | grep "/$1-$1-[0-9]*$" | xargs -r kubectl --context kind-ebr -n "$NS" delete --wait=false >/dev/null
}

kubectl --context kind-ebr create namespace "$NS" >/dev/null
until k get serviceaccount default >/dev/null 2>&1; do sleep 1; done
k run ctl --image=gcr.io/etcd-development/etcd:v3.5.27 --command -- etcd --data-dir=/tmp/ctl >/dev/null
k wait pod/ctl --for=condition=Ready --timeout=3m >/dev/null

say "image $IMAGE"
etcd warm 3 >/dev/null
ready warm 3 400
kept warm warm
gone warm

say "a first start of three members, seconds from the Etcd's creation to each member ready"
for i in 1 2 3; do
  etcd "fresh-$i" 3 >/dev/null
  ready "fresh-$i" 3 400
  say "  fresh-$i: $(after "fresh-$i" "$(born "fresh-$i")")"
  kept "fresh-$i" "fresh-$i"
  [ "$i" = 3 ] || gone "fresh-$i"
done
ctl --endpoints=http://fresh-3-client."$NS".svc:2379 put mark before >/dev/null
cluster fresh-3

say "all three members restart at once, seconds from the deletion to each member ready"
for i in 1 2 3; do
  held fresh-3
  t0=$(date +%s)
  k delete pod -l app.kubernetes.io/name=fresh-3 --wait=false >/dev/null
  sleep 3
  ready fresh-3 3 400
  say "  restart-$i: $(after fresh-3 "$t0")"
  kept fresh-3 "restart-$i"
done
cluster fresh-3

say "one member of three restarts, seconds from its deletion to the member ready"
held fresh-3
t0=$(date +%s)
k delete pod fresh-3-2 --wait=false >/dev/null
sleep 3
ready fresh-3 3 400
say "  alone: $(after fresh-3 "$t0" | tr -d ' ' | tr ',' '\n' | sort -n | tail -1)"
kept fresh-3 alone
cluster fresh-3

say "an Etcd of three is created again over its three volumes, seconds from its creation"
for i in 1 2; do
  k delete etcd fresh-3 --timeout=3m >/dev/null
  k wait pod -l app.kubernetes.io/name=fresh-3 --for=delete --timeout=3m >/dev/null 2>&1
  etcd fresh-3 3 >/dev/null
  ready fresh-3 3 400
  say "  back-$i: $(after fresh-3 "$(born fresh-3)")"
  objects fresh-3
  kept fresh-3 "back-$i"
  cluster fresh-3
done
gone fresh-3

say "one member grows to three while it is ready, seconds from the edit"
etcd calm 1 >/dev/null
ready calm 1 200
ctl --endpoints=http://calm-client."$NS".svc:2379 put mark before >/dev/null
t0=$(date +%s)
grown calm >/dev/null
ready calm 3 400
say "  calm: $(after calm "$t0")"
kept calm calm
cluster calm
gone calm

say "one member grows to three while it restarts, seconds from the edit"
for i in 1 2 3; do
  etcd "grow-$i" 1 free >/dev/null
  ready "grow-$i" 1 200
  ctl --endpoints="http://grow-$i-client.$NS.svc:2379" put mark before >/dev/null
  t0=$(date +%s)
  k delete pod "grow-$i-0" --wait=false >/dev/null
  grown "grow-$i" >/dev/null
  sleep 3
  ready "grow-$i" 3 400
  say "  grow-$i: $(after "grow-$i" "$t0")"
  objects "grow-$i"
  kept "grow-$i" "grow-$i"
  config "grow-$i" "grow-$i"
  cluster "grow-$i"
  gone "grow-$i"
done

say "a new Etcd of one member grows to three as soon as its StatefulSet exists, seconds from the edit"
etcd quick 1 >/dev/null
until k get statefulset quick >/dev/null 2>&1; do sleep 0.1; done
t0=$(date +%s)
grown quick >/dev/null
ready quick 3 400
say "  quick: $(after quick "$t0")"
objects quick
kept quick quick
config quick quick
cluster quick
gone quick

say "an Etcd is created again over the volume of its one member and grows to three a moment later, seconds from the edit"
for pause in 0.2 0.4 0.6 0.8 1.0 1.2; do
  i=again-${pause/./}
  etcd "$i" 1 free >/dev/null
  ready "$i" 1 200
  ctl --endpoints="http://$i-client.$NS.svc:2379" put mark before >/dev/null
  k delete etcd "$i" --timeout=3m >/dev/null
  k wait pod "$i-0" --for=delete --timeout=3m >/dev/null 2>&1
  etcd "$i" 1 free >/dev/null
  until k get statefulset "$i" >/dev/null 2>&1; do sleep 0.05; done
  sleep "$pause"
  t0=$(date +%s)
  grown "$i" >/dev/null
  ready "$i" 3 400
  say "  $i, $pause s after the StatefulSet: $(after "$i" "$t0")"
  objects "$i"
  kept "$i" "$i"
  config "$i" "$i"
  cluster "$i"
  gone "$i"
done

say "an Etcd is created again with three members over the volume of its one member, seconds from its creation"
etcd over 1 >/dev/null
ready over 1 200
ctl --endpoints=http://over-client."$NS".svc:2379 put mark before >/dev/null
k delete etcd over --timeout=3m >/dev/null
k wait pod over-0 --for=delete --timeout=3m >/dev/null 2>&1
etcd over 3 >/dev/null
ready over 3 400
say "  over: $(after over "$(born over)")"
objects over
kept over over
config over over
cluster over
gone over

kubectl --context kind-ebr -n druid logs deploy/etcd-druid --timestamps >"$OUT/etcd-druid.log" 2>&1
say "what the sidecars said"
grep -h -o 'msg="[^"]*\(bootstrapping\|scale-up\|learner\|has a holder\|scheduled\|is ready\|been started\|WAL is present\|cluster state is\)[^"]*"' "$OUT"/*.log | sort | uniq -c | sort -rn | head -40 | tee -a "$OUT/result.txt"
