#!/usr/bin/env bash
# bucket.sh <image> <directory>: on the kind cluster of the current context, with etcd-druid in it, starts etcds with a bucket whose
# third member is late, and scales etcds up while their first member restarts. The sidecar is <image>, the results go to <directory>.
set -uo pipefail
eval "$(sed '/^kubectl --context kind-ebr create namespace/,$d' "$(dirname "$0")/measure.sh")"

VERSITYGW=mirror.gcr.io/versity/versitygw:v1.10.0@sha256:89cad13cc981986ee284cbafea4613f9533ce6fd5f37a2c96c4c4fb8adb3a316
AWS=mirror.gcr.io/amazon/aws-cli:2.39.3@sha256:d557b3524475d70dd3104cf44d96568ee3188897b73a6ece2b37aa50e1af362f

store() { # name: the Etcds made from now on keep their snapshots in the bucket, under this name
  STORE="    store:
      provider: S3
      container: etcd
      prefix: $1
      endpointOverride: http://versitygw.$NS.svc:7070
      secretRef: {name: store}"
}

kubectl --context kind-ebr create namespace "$NS" >/dev/null
until k get serviceaccount default >/dev/null 2>&1; do sleep 1; done
k run ctl --image=gcr.io/etcd-development/etcd:v3.5.27 --command -- etcd --data-dir=/tmp/ctl >/dev/null
access=$(openssl rand -hex 10) secret=$(openssl rand -hex 20)
k create secret generic store --from-literal=accessKeyID="$access" --from-literal=secretAccessKey="$secret" --from-literal=region=us-east-1 --from-literal=s3ForcePathStyle=true >/dev/null
k apply -f - >/dev/null <<YAML
apiVersion: apps/v1
kind: Deployment
metadata:
  name: versitygw
spec:
  selector:
    matchLabels: {app: versitygw}
  template:
    metadata:
      labels: {app: versitygw}
    spec:
      containers:
        - name: versitygw
          image: $VERSITYGW
          args: ["--port", ":7070", "posix", "/data"]
          env:
            - name: ROOT_ACCESS_KEY
              valueFrom: {secretKeyRef: {name: store, key: accessKeyID}}
            - name: ROOT_SECRET_KEY
              valueFrom: {secretKeyRef: {name: store, key: secretAccessKey}}
          readinessProbe:
            tcpSocket: {port: 7070}
          volumeMounts:
            - {name: data, mountPath: /data}
      volumes:
        - name: data
          emptyDir: {}
---
apiVersion: v1
kind: Service
metadata:
  name: versitygw
spec:
  selector: {app: versitygw}
  ports:
    - port: 7070
YAML
k wait pod/ctl --for=condition=Ready --timeout=3m >/dev/null
k wait deployment/versitygw --for=condition=Available --timeout=3m >/dev/null
k run bucket --image="$AWS" --restart=Never --env=AWS_ACCESS_KEY_ID="$access" --env=AWS_SECRET_ACCESS_KEY="$secret" --env=AWS_DEFAULT_REGION=us-east-1 -- \
  --endpoint-url "http://versitygw.$NS.svc:7070" s3api create-bucket --bucket etcd >/dev/null
k wait pod/bucket --for=jsonpath='{.status.phase}'=Succeeded --timeout=3m >/dev/null || k logs bucket | tee -a "$OUT/result.txt"

say "image $IMAGE"
store warm
etcd warm 3 >/dev/null
ready warm 3 400
kept warm warm
gone warm

say "a first start of three members with a bucket, seconds from the Etcd's creation to each member ready"
for i in 1 2; do
  store "fresh-$i"
  etcd "fresh-$i" 3 >/dev/null
  ready "fresh-$i" 3 400
  say "  fresh-$i: $(after "fresh-$i" "$(born "fresh-$i")")"
  kept "fresh-$i" "fresh-$i"
  cluster "fresh-$i"
  gone "fresh-$i"
done

say "the same, the node of the third member kept back for some seconds after the sidecars of the others run"
for pause in 1 4 7 9 11 13 15 17 20 26; do
  i=late-$pause
  store "$i"
  kubectl --context kind-ebr cordon ebr-worker3 >/dev/null
  etcd "$i" 3 >/dev/null
  until [ "$(members "$i" | jq '[.items[] | select(any(.status.containerStatuses[]?; .name == "backup-restore" and .state.running != null))] | length')" = 2 ]; do sleep 0.2; done
  sleep "$pause"
  kubectl --context kind-ebr uncordon ebr-worker3 >/dev/null
  ready "$i" 3 400
  say "  $i: $(after "$i" "$(born "$i")")"
  kept "$i" "$i"
  cluster "$i"
  gone "$i"
done

say "the first member, which has sent its heartbeat, restarts while the Etcd grows to three, seconds from the edit"
for i in held-1 held-2 heldstore-1 heldstore-2; do
  STORE=""
  [ "${i%-*}" = heldstore ] && store "$i"
  etcd "$i" 1 free >/dev/null
  ready "$i" 1 200
  ctl --endpoints="http://$i-client.$NS.svc:2379" put mark before >/dev/null
  until [ -n "$(k get lease "$i-0" -o jsonpath='{.spec.holderIdentity}')" ]; do sleep 1; done
  t0=$(date +%s)
  k delete pod "$i-0" --wait=false >/dev/null
  grown "$i" >/dev/null
  sleep 3
  ready "$i" 3 400
  say "  $i: $(after "$i" "$t0")"
  objects "$i"
  kept "$i" "$i"
  config "$i" "$i"
  cluster "$i"
  gone "$i"
done

kubectl --context kind-ebr -n druid logs deploy/etcd-druid --timestamps >"$OUT/etcd-druid.log" 2>&1
