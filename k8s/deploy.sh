#!/usr/bin/env bash
# 生产 K8s 一键部署脚本（本地 8GB 环境无集群，此脚本留给真实多机集群）
set -euo pipefail

NAMESPACE=mall
REGISTRY="${REGISTRY:-registry.example.com/mall}"
TAG="${TAG:-1.0.0}"
MANIFESTS="$(dirname "$0")"
ROLLOUT_TIMEOUT="${ROLLOUT_TIMEOUT:-20m}"

wait_for_workload() {
  kubectl -n "$NAMESPACE" rollout status "deploy/$1" --timeout="$ROLLOUT_TIMEOUT"
}

read_workload() {
  local name="$1" env_path query
  env_path=".spec.template.spec.containers[?(@.name==\"$name\")].env"
  query='{.spec.template.metadata.annotations.mall/admission-mode}{"|"}'
  query+="{${env_path}[?(@.name==\"SECKILL_ADMISSION_MODE\")].value}{\"|\"}"
  query+="{${env_path}[?(@.name==\"MALL_SECKILL_ADMISSION_ACCEPTING\")].value}{\"|\"}{.spec.replicas}"
  if [[ "$name" == mall-gateway ]]; then
    query+="{\"|\"}{${env_path}[?(@.name==\"GATEWAY_ADAPTIVE_KAFKA_PEER_ENABLED\")].value}"
    query+='{"|"}{.metadata.annotations.mall/delivery-verified}'
  else
    query+="{\"|\"}{${env_path}[?(@.name==\"MALL_SECKILL_KAFKA_DURABLE_ACTIVITY_PARTITIONS\")].value}"
  fi
  kubectl -n "$NAMESPACE" get deployment "$name" --ignore-not-found -o "jsonpath=$query"
}

check_drained_pods() {
  local pods app phase drain ready=false query
  query='{range .items[*]}{.metadata.labels.app}{"|"}{.status.phase}{"|"}'
  query+='{.spec.containers[?(@.name=="seckill-service")].env[?(@.name=="MALL_SECKILL_ADMISSION_ACCEPTING")].value}{"\n"}{end}'
  pods="$(kubectl -n "$NAMESPACE" get pods -l 'app in (seckill-service,seckill-service-ha,seckill-service-peer)' -o "jsonpath=$query")"
  while IFS='|' read -r app phase drain; do
    if [[ "$phase" == Succeeded || "$phase" == Failed ]]; then continue; fi
    if [[ "$app" == seckill-service-peer && "$drain" == false ]]; then continue; fi
    if [[ "$app" != seckill-service || "$drain" != false ]]; then
      echo "仍有旧秒杀 Pod 或无法确认 MALL_SECKILL_ADMISSION_ACCEPTING=false，请检查在途实例" >&2
      exit 1
    fi
    if [[ "$phase" == Running ]]; then ready=true; fi
  done <<<"$pods"
  if [[ "$ready" != true ]]; then
    echo "未找到已配置停收的运行中秒杀 Pod" >&2
    exit 1
  fi
}

read_peer_workloads() {
  local name state owner replicas
  active_peers=()
  managed_peers=false
  for name in order-service-peer seckill-service-peer; do
    state="$(kubectl -n "$NAMESPACE" get deployment "$name" --ignore-not-found -o 'jsonpath={.metadata.labels.mall/delivery}{"|"}{.spec.replicas}')"
    if [[ -z "$state" ]]; then continue; fi
    IFS='|' read -r owner replicas <<<"$state"
    if [[ "$owner" != peer ]]; then
      if [[ "$peers" == true || "$changing_mode" == true ]]; then
        echo "$name 缺少 mall/delivery=peer 标签，不能接管现有部署" >&2
        exit 1
      fi
      continue
    fi
    managed_peers=true
    if [[ ! "$replicas" =~ ^[0-9]+$ ]]; then
      echo "无法核实 $name 的副本数" >&2
      exit 1
    fi
    if [[ "$replicas" != 0 ]]; then active_peers+=("$name"); fi
  done
}

delivery_metrics_ready() {
  awk -v require_peers="$1" '
    function label(key, val) {
      return $1 ~ ("[{,]" key "=\"" val "\"[,}]")
    }
    function number(value) {
      return value ~ /^[0-9]+([.][0-9]+)?([eE][+-]?[0-9]+)?$/
    }
    BEGIN {
      if (require_peers == "kafka") {
        stages["order-kafka-durable-v1-group"] = "order"
      } else {
        stages["order-admission-v2-group"] = "order"
      }
      stages["seckill-sold-counter-group"] = "sales"
      if (require_peers == "both") {
        stages["order-admission-v2-group-peer"] = "order"
        stages["seckill-sold-counter-group-peer"] = "sales"
      }
    }
    { sub(/\r$/, "") }
    require_peers == "kafka" && $1 ~ /^mall_gateway_adaptive_kafka_source\{/ {
      sources++
      if (!label("topic", "seckill-kafka-durable-v1") || !label("group", "order-kafka-durable-v1-group") ||
          !number($2) || $2 + 0 != 1) bad = 1
    }
    $1 ~ /^mall_gateway_delivery_ready\{/ {
      for (group in stages) {
        if (label("group", group) && label("stage", stages[group])) {
          counts[group]++
          if (!number($2) || $2 + 0 != 1) bad = 1
        }
      }
    }
    $1 ~ /^mall_gateway_adaptive_kafka_sample_age_ms(\{|$)/ {
      ages++
      if (!number($2) || $2 + 0 > 2500) bad = 1
    }
    $1 ~ /^mall_gateway_adaptive_kafka_admitting(\{|$)/ {
      gates++
      if (!number($2) || $2 + 0 != 1) bad = 1
    }
    END {
      if (bad || ages != 1 || gates != 1 || (require_peers == "kafka" && sources != 1)) exit 1
      for (group in stages) if (counts[group] != 1) exit 1
    }
  '
}

gateway_sample() {
  local pods query pod phase ready terminating seen=false url
  query='{range .items[*]}{.metadata.name}{"|"}{.status.phase}{"|"}{.status.conditions[?(@.type=="Ready")].status}{"|"}{.metadata.deletionTimestamp}{"\n"}{end}'
  pods="$(kubectl -n "$NAMESPACE" get pods -l app=mall-gateway --request-timeout=5s -o "jsonpath=$query")" || return 1
  while IFS='|' read -r pod phase ready terminating; do
    if [[ -n "$terminating" || "$phase" == Succeeded || "$phase" == Failed ]]; then continue; fi
    if [[ "$phase" != Running || "$ready" != True || -z "$pod" ]]; then
      if [[ "$1" == kafka ]]; then return 1; fi
      continue
    fi
    seen=true
    url="/api/v1/namespaces/$NAMESPACE/pods/$pod:8080/proxy/actuator/prometheus"
    url+="?includedNames=mall_gateway_adaptive_kafka_source,mall_gateway_delivery_ready,mall_gateway_adaptive_kafka_sample_age_ms,mall_gateway_adaptive_kafka_admitting"
    kubectl get --request-timeout=5s --raw "$url" | delivery_metrics_ready "$1" || return 1
  done <<<"$pods"
  [[ "$seen" == true ]]
}

kafka_backend_metrics() {
  awk -v expected="$accepting" -v app="$1" -v width="$activity_partitions" '
    BEGIN {
      prefix = "mall_" app "_kafka_durable_"
      exact[prefix "activity_partitions"] = width
      if (app == "order") {
        exact[prefix "batch_redis_enabled"] = 1
        minimum[prefix "segment_limit"] = 2
      } else {
        exact[prefix "protection_healthy"] = 1
        exact["mall_seckill_admission_backlog_healthy"] = 1
        exact["mall_seckill_admission_backlog_enforcing"] = 1
        exact["mall_seckill_admission_backlog_admitting"] = expected == "true" ? 1 : 0
        minimum[prefix "protection_min_isr"] = 2
        minimum[prefix "protection_min_rf"] = 3
      }
      minimum[prefix "topic_partitions"] = width
    }
    {
      sub(/\r$/, "")
      name = $1
      sub(/\{.*/, "", name)
      if ((name in exact) || (name in minimum)) {
        counts[name]++
        if ($2 !~ /^[0-9]+([.]0+)?$/) bad = 1
        if ((name in exact) && $2 + 0 != exact[name]) bad = 1
        if ((name in minimum) && $2 + 0 < minimum[name]) bad = 1
        if (name == prefix "topic_partitions") partitions = $2 + 0
      }
    }
    END {
      if (bad) exit 1
      for (key in exact) if (counts[key] != 1) exit 1
      for (key in minimum) if (counts[key] != 1) exit 1
      printf "%d", partitions
    }
  '
}

kafka_backend_sample() {
  local pods query pod phase ready terminating seen url app port names measured partitions=''
  query='{range .items[*]}{.metadata.name}{"|"}{.status.phase}{"|"}{.status.conditions[?(@.type=="Ready")].status}{"|"}{.metadata.deletionTimestamp}{"\n"}{end}'
  for app in order seckill; do
    seen=false
    names="mall_${app}_kafka_durable_activity_partitions,mall_${app}_kafka_durable_topic_partitions"
    if [[ "$app" == order ]]; then
      port=8083
      names+=",mall_order_kafka_durable_segment_limit,mall_order_kafka_durable_batch_redis_enabled"
    else
      port=8082
      names+=",mall_seckill_kafka_durable_protection_healthy,mall_seckill_kafka_durable_protection_min_isr,mall_seckill_kafka_durable_protection_min_rf"
      names+=",mall_seckill_admission_backlog_healthy,mall_seckill_admission_backlog_enforcing,mall_seckill_admission_backlog_admitting"
    fi
    pods="$(kubectl -n "$NAMESPACE" get pods -l "app=$app-service" --request-timeout=5s -o "jsonpath=$query")" || return 1
    while IFS='|' read -r pod phase ready terminating; do
      if [[ -n "$terminating" || "$phase" == Succeeded || "$phase" == Failed ]]; then continue; fi
      if [[ "$phase" != Running || "$ready" != True || -z "$pod" ]]; then return 1; fi
      seen=true
      url="/api/v1/namespaces/$NAMESPACE/pods/$pod:$port/proxy/actuator/prometheus?includedNames=$names"
      measured="$(kubectl get --request-timeout=5s --raw "$url" | kafka_backend_metrics "$app")" || return 1
      if [[ ! "$measured" =~ ^[1-9][0-9]*$ || ( -n "$partitions" && "$measured" != "$partitions" ) ]]; then return 1; fi
      partitions="$measured"
    done <<<"$pods"
    [[ "$seen" == true ]] || return 1
  done
}

wait_for_delivery() {
  local expected="$1" timeout="${MALL_DELIVERY_READY_TIMEOUT_SECONDS:-60}" consecutive=0
  if [[ ! "$timeout" =~ ^[1-9][0-9]{0,4}$ ]] || (( timeout < 4 )); then
    echo "MALL_DELIVERY_READY_TIMEOUT_SECONDS 必须为 4 到 99999 的整数" >&2
    exit 1
  fi
  local deadline=$((SECONDS + timeout))
  while (( SECONDS < deadline )); do
    if gateway_sample "$expected" && { [[ "$expected" != kafka ]] || kafka_backend_sample; }; then
      consecutive=$((consecutive + 1))
      if (( consecutive >= 2 && SECONDS < deadline )); then
        echo "消费组交接已核验 $expected"
        return
      fi
    else
      consecutive=0
    fi
    sleep 3
  done
  echo "消费组交接超时 $expected，请检查 pods/proxy 权限、网关采样新鲜度和建单及销量消费组" >&2
  return 1
}

stop_managed_peers() {
  local name pods deadline
  read_peer_workloads
  if [[ "${1:-false}" == true || "${#active_peers[@]}" != 0 ]]; then
    wait_for_delivery primary
  fi
  for name in "${active_peers[@]}"; do
    kubectl -n "$NAMESPACE" scale "deployment/$name" --replicas=0
  done
  deadline=$((SECONDS + 120))
  while (( SECONDS < deadline )); do
    pods="$(kubectl -n "$NAMESPACE" get pods -l 'app in (order-service-peer,seckill-service-peer)' \
      --field-selector='status.phase!=Succeeded,status.phase!=Failed' --request-timeout=5s -o name)"
    if [[ -z "$pods" ]]; then return; fi
    sleep 2
  done
  echo "旧 peer Pod 仍未退出，停止交接" >&2
  exit 1
}

mark_peer_readiness() {
  kubectl -n "$NAMESPACE" annotate deployment mall-gateway "mall/delivery-verified=$1" --overwrite
}

config_sha256() {
  if command -v sha256sum >/dev/null; then
    sha256sum
  else
    shasum -a 256
  fi | awk '{print $1}'
}

apply_workload() {
  local name="$1"
  awk -v name="$name" '
    function emit() {
      if (selected) {
        printf "%s", doc
        found++
      }
      doc = ""
      selected = 0
    }
    { sub(/\r$/, "") }
    /^---[[:space:]]*$/ { emit(); next }
    { doc = doc $0 ORS }
    /^  name: / && $2 == name { selected = 1 }
    END { emit(); if (found != 1) exit 1 }
  ' "$MANIFESTS/deployments.yaml" | render_workload "$name" "${2:-primary}" | kubectl apply -f -
}

render_workload() {
  local retained=0
  case "$1" in
    mall-gateway) retained="${gateway_replicas:-0}" ;;
    seckill-service) retained="${seckill_replicas:-0}" ;;
    order-service) retained="${order_replicas:-0}" ;;
    coupon-service) retained="${coupon_replicas:-0}" ;;
  esac
  awk -v name="$1" -v registry="$REGISTRY" -v tag="$TAG" -v digest="$digest" -v mode="$mode" \
      -v accepting="$accepting" -v replicas="$retained" -v lanes="$activity_partitions" -v role="${2:-primary}" -v peers="$peers" '
    BEGIN { peer = (role == "peer") }
    { sub(/\r$/, "") }
    /^  name:/ && peer { print "  name: " name "-peer"; print "  labels: {mall/delivery: peer}"; next }
    /^  replicas:/ && peer { print "  replicas: 1"; next }
    /^            - name: SPRING_KAFKA_LISTENER_CONCURRENCY$/ && peer {
      print
      if ((getline) != 1 || $1 != "value:") exit 2
      print "              value: \"4\""
      next
    }
    /^ +app: / && peer { sub(/app: .+$/, "app: " name "-peer") }
    /^      terminationGracePeriodSeconds:/ && peer {
      print "      affinity:"
      print "        podAntiAffinity:"
      print "          requiredDuringSchedulingIgnoredDuringExecution:"
      print "            - topologyKey: kubernetes.io/hostname"
      print "              labelSelector:"
      print "                matchLabels: {app: " name "}"
    }
    /^          image: registry\.example\.com\/mall\// {
      split($2, image, "/")
      sub(/:.*/, "", image[3])
      print "          image: " registry "/" image[3] ":" tag
      next
    }
    /^  replicas:/ && !peer && replicas + 0 > $2 {
      print "  replicas: " replicas
      next
    }
    { print }
    /^      annotations:$/ {
      printf "        mall/common-config-sha256: \"%s\"\n", digest
      if (name == "seckill-service" || name == "mall-gateway" || name == "order-service") {
        printf "        mall/admission-mode: \"%s\"\n", mode
      }
    }
    /^          env:$/ {
      if (name == "mall-gateway") {
        print "            - name: GATEWAY_ADAPTIVE_KAFKA_PEER_ENABLED"
        printf "              value: \"%s\"\n", peers
      }
      if (name == "order-service" || name == "seckill-service") {
        print "            - name: MALL_KAFKA_HOT_PEER"
        printf "              value: \"%s\"\n", peer ? "true" : "false"
      }
      if (mode == "redis-kafka-durable" && (name == "order-service" || name == "seckill-service")) {
        print "            - name: MALL_SECKILL_KAFKA_DURABLE_ACTIVITY_PARTITIONS"
        printf "              value: \"%s\"\n", lanes
        if (name == "order-service") {
          print "            - name: MALL_ORDER_KAFKA_DURABLE_BATCH_ENABLED"
          print "              value: \"true\""
          print "            - name: MALL_ORDER_KAFKA_DURABLE_BATCH_REDIS"
          print "              value: \"true\""
        }
      }
      if (peer) {
        print "            - name: SPRING_CLOUD_NACOS_DISCOVERY_REGISTER_ENABLED"
        print "              value: \"false\""
        print "            - name: SPRING_CLOUD_SERVICE_REGISTRY_AUTO_REGISTRATION_ENABLED"
        print "              value: \"false\""
      }
      if (name == "seckill-service" && (peer || accepting != "")) {
        print "            - name: MALL_SECKILL_ADMISSION_ACCEPTING"
        printf "              value: \"%s\"\n", peer ? "false" : accepting
      }
    }
  '
}

echo "==> 1/4 创建命名空间与配置"
awk '/^---/ { exit } { print }' "$MANIFESTS/namespace-configmap.yaml" | kubectl apply -f -
current_mode="$(kubectl -n "$NAMESPACE" get configmap mall-common-config --ignore-not-found -o 'jsonpath={.data.SECKILL_ADMISSION_MODE}')"
seckill_state="$(read_workload seckill-service)"
order_state="$(read_workload order-service)"
coupon_replicas="$(kubectl -n "$NAMESPACE" get deployment coupon-service --ignore-not-found -o 'jsonpath={.spec.replicas}')"
IFS='|' read -r order_template order_mode _ order_replicas order_partitions <<<"$order_state"
gateway_state="$(read_workload mall-gateway)"
IFS='|' read -r seckill_template seckill_mode current_accepting seckill_replicas seckill_partitions <<<"$seckill_state"
IFS='|' read -r gateway_template gateway_mode _ gateway_replicas existing_peers verified_peers <<<"$gateway_state"
for replicas in "$seckill_replicas" "$order_replicas" "$coupon_replicas" "$gateway_replicas"; do
  if [[ -n "$replicas" && ! "$replicas" =~ ^[0-9]+$ ]]; then
    echo "无法核实当前服务副本数" >&2
    exit 1
  fi
done
existing_mode="${current_mode:-${seckill_mode:-${gateway_mode:-${order_mode:-${seckill_template:-${gateway_template:-${order_template:-redis-sharded}}}}}}}"
mode="${SECKILL_ADMISSION_MODE:-$existing_mode}"
accepting="${MALL_SECKILL_ADMISSION_ACCEPTING:-$current_accepting}"
peers="${MALL_DELIVERY_PEERS:-${existing_peers:-false}}"
case "$peers" in
  true)
    if [[ "$mode" != sql-durable ]]; then
      echo "MALL_DELIVERY_PEERS requires sql-durable" >&2
      exit 1
    fi
    ;;
  false) ;;
  *) echo "Unsupported MALL_DELIVERY_PEERS" >&2; exit 1 ;;
esac
case "$mode" in
  redis-sharded|sql-durable|redis-kafka-durable) ;;
  *) echo "Unsupported SECKILL_ADMISSION_MODE" >&2; exit 1 ;;
esac
case "$accepting" in
  true|false|'') ;;
  *) echo "Unsupported MALL_SECKILL_ADMISSION_ACCEPTING" >&2; exit 1 ;;
esac
if [[ -n "$order_mode" && "$order_mode" != "$mode" ]] || [[ -n "$seckill_mode" && "$seckill_mode" != "$mode" ]] || [[ -n "$gateway_mode" && "$gateway_mode" != "$mode" ]]; then
  echo "SECKILL_ADMISSION_MODE 冲突，请先统一秒杀服务和网关显式 env 与目标受理模式" >&2
  exit 1
fi
activity_partitions="${MALL_SECKILL_KAFKA_DURABLE_ACTIVITY_PARTITIONS:-${seckill_partitions:-${order_partitions:-1}}}"
changing_partitions=false
if [[ "$mode" == redis-kafka-durable ]]; then
  case "$activity_partitions" in
    1|2|4|8) ;;
    *) echo "Unsupported MALL_SECKILL_KAFKA_DURABLE_ACTIVITY_PARTITIONS" >&2; exit 1 ;;
  esac
  if [[ "$existing_mode" == "$mode" ]] &&
      { [[ -n "$seckill_state" && "${seckill_partitions:-1}" != "$activity_partitions" ]] ||
        [[ -n "$order_state" && "${order_partitions:-1}" != "$activity_partitions" ]]; }; then
    changing_partitions=true
  fi
fi
changing_mode=false
if [[ "$changing_partitions" == true ]] ||
    [[ -n "$current_mode$seckill_state$gateway_state$order_state" && "$existing_mode" != "$mode" ]] ||
    [[ -n "$order_template" && "$order_template" != "$mode" ]] ||
    [[ -n "$seckill_template" && "$seckill_template" != "$mode" ]] ||
    [[ -n "$gateway_template" && "$gateway_template" != "$mode" ]]; then
  if [[ "$current_accepting" != false || "${MALL_SECKILL_ADMISSION_ACCEPTING:-}" != false || -z "${SECKILL_ADMISSION_MODE:-}" ]]; then
    echo "SECKILL_ADMISSION_MODE 变更前须先以原协议发布 MALL_SECKILL_ADMISSION_ACCEPTING=false，排空并核账后显式指定新协议，切换期间保持停收" >&2
    exit 1
  fi
  changing_mode=true
  wait_for_workload seckill-service
  check_drained_pods
elif [[ "$current_accepting" == false && "$accepting" == true ]]; then
  wait_for_workload seckill-service
  wait_for_workload mall-gateway
  check_drained_pods
fi
if [[ -z "$(kubectl -n "$NAMESPACE" get secret mall-jwt-signing -o 'jsonpath={.data.JWT_SECRET}')" ]]; then
  echo "Provision mall-jwt-signing with JWT_SECRET before deploying" >&2
  exit 1
fi
if [[ -z "$(kubectl -n "$NAMESPACE" get secret mall-service-auth -o 'jsonpath={.data.MALL_INTERNAL_KEY}')" ]]; then
  echo "Provision mall-service-auth with MALL_INTERNAL_KEY before deploying" >&2
  exit 1
fi

read_peer_workloads
verify_enable=false
verify_disable=false
resume_after_verification=false
if [[ "$peers" == true ]] && [[ "$existing_peers" != true || "$verified_peers" != true || "${#active_peers[@]}" != 2 || "$changing_mode" == true ]]; then
  verify_enable=true
  if [[ "$current_accepting" == false && "$accepting" == true ]]; then
    accepting=false
    resume_after_verification=true
  fi
fi
sql_already_deployed=false
if [[ "$mode" == sql-durable && "$current_mode" == "$mode" && "$seckill_template" == "$mode" && "$gateway_template" == redis-sharded ]]; then
  sql_already_deployed=true
fi
if [[ "$changing_mode" == true && "$sql_already_deployed" == false ]]; then
  stop_managed_peers "$existing_peers"
  if [[ "$verified_peers" == true ]]; then mark_peer_readiness false; fi
elif [[ "$peers" == false && ( "$existing_peers" == true || "${#active_peers[@]}" != 0 ) ]]; then
  verify_disable=true
elif [[ "$verify_enable" == true && "$verified_peers" == true ]]; then
  mark_peer_readiness false
fi

verify_kafka=false
resume_kafka=false
rollout=(seckill-service order-service coupon-service)
if [[ "$mode" == redis-kafka-durable ]]; then
  if [[ "$accepting" != false || "$changing_mode" == true || -z "$seckill_state" ]]; then
    rollout=(order-service coupon-service seckill-service)
    verify_kafka=true
  fi
  if [[ "$accepting" != false ]]; then
    if [[ -z "$seckill_state" || -z "$gateway_state" || -z "$order_state" || "$current_accepting" == false ]]; then
      resume_kafka=true
      accepting=false
    else
      accepting=true
    fi
  fi
fi
echo "==> 2/4 更新配置，受理模式 $mode"
sed "s/^  SECKILL_ADMISSION_MODE:.*/  SECKILL_ADMISSION_MODE: \"$mode\"/" "$MANIFESTS/namespace-configmap.yaml" | kubectl apply -f -
snapshot="$(kubectl -n "$NAMESPACE" get configmap mall-common-config -o 'jsonpath={.data.SECKILL_ADMISSION_MODE}{"\n"}{.data}')"
if [[ "${snapshot%%$'\n'*}" != "$mode" || "$snapshot" != *$'\n'* ]]; then
  echo "SECKILL_ADMISSION_MODE 与已应用的配置不一致，停止更新工作负载" >&2
  exit 1
fi
digest="$(printf '%s' "${snapshot#*$'\n'}" | config_sha256)"
if [[ ! "$digest" =~ ^[a-f0-9]{64}$ ]]; then
  echo "无法计算 mall-common-config 摘要" >&2
  exit 1
fi
apply_workload order-exports
echo "==> 3/4 按依赖顺序部署 ${REGISTRY}:${TAG}"
for name in "${rollout[@]}"; do
  apply_workload "$name"
  wait_for_workload "$name"
done
if [[ "$peers" == true ]]; then
  for name in seckill-service order-service; do
    apply_workload "$name" peer
    wait_for_workload "$name-peer"
  done
elif [[ "$verify_disable" == true && "$existing_peers" == true ]]; then
  wait_for_delivery primary
  if [[ "$verified_peers" == true ]]; then mark_peer_readiness false; fi
fi
render_workload mall-gateway < "$MANIFESTS/gateway.yaml" | kubectl apply -f -
wait_for_workload mall-gateway
if [[ "$verify_kafka" == true ]]; then
  wait_for_delivery kafka
  if [[ "$resume_kafka" == true ]]; then
    check_drained_pods
    accepting=true
    if ! apply_workload seckill-service || ! wait_for_workload seckill-service || ! wait_for_delivery kafka; then
      echo "方案四开放后校验失败，回退至停收状态" >&2
      accepting=false
      apply_workload seckill-service
      wait_for_workload seckill-service
      check_drained_pods
      exit 1
    fi
  fi
fi
if [[ "$verify_enable" == true ]]; then
  wait_for_delivery both
  if [[ "$resume_after_verification" == true ]]; then
    accepting=true
    apply_workload seckill-service
    wait_for_workload seckill-service
    wait_for_delivery both
  fi
  mark_peer_readiness true
elif [[ "$verify_disable" == true ]]; then
  stop_managed_peers true
elif [[ "$peers" == false && "$managed_peers" == true && ( "$changing_mode" == false || "$sql_already_deployed" == true ) ]]; then
  stop_managed_peers
fi
kubectl apply -f "$MANIFESTS/services-hpa-ingress.yaml"

echo "==> 4/4 部署 HA 增强（PDB / NetworkPolicy / 反亲和）"
kubectl apply -f "$MANIFESTS/ha-production-addon.yaml"

echo "==> 部署完成，当前 Pod："
kubectl -n "$NAMESPACE" get pods -o wide
