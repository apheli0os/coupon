set -u
set -o pipefail

gateway_metrics() {
  local primary_order=1 primary_sales=1 peer_order=1 peer_sales=1 age=122.9 admitting=1 peer_stage=sales
  case "$metrics_case" in
    ok) ;;
    no-proxy) echo "Forbidden pods/proxy" >&2; return 1 ;;
    stale) age=2501 ;;
    unknown) age=-1 ;;
    nan) age=NaN ;;
    stopped) admitting=0 ;;
    retry) if (( mock_delay == 0 )); then age=9999; fi ;;
    one-fresh) if (( mock_delay > 0 )); then age=9999; fi ;;
    missing-age) age='' ;;
    peer-order-down) peer_order=0 ;;
    peer-sales-down) peer_sales=0 ;;
    wrong-stage) peer_stage=order ;;
    primary-order-down) primary_order=0 ;;
    primary-sales-down) primary_sales=0 ;;
    partial-gateway) if [[ "$1" == *gateway-b:* ]]; then primary_order=0; fi ;;
    primary-after-rollout) if [[ "$gateway_rolled" == true ]]; then primary_sales=0; fi ;;
    wrong-kafka-group|wrong-source|low-isr|low-replicas|no-sale|unguarded|bad-reopen|unexpected-admission|missing-sample|order-width|sale-width|different-topic-width|no-batch|no-order|unready-gateway) ;;
    sql-after-gateway) if [[ "$gateway_rolled" != true ]]; then return 1; fi ;;
    single-only) ;;
    *) echo "Unexpected metrics case $metrics_case" >&2; return 2 ;;
  esac
  if [[ -n "$age" ]]; then printf 'mall_gateway_adaptive_kafka_sample_age_ms{application="mall-gateway",} %s\n' "$age"; fi
  printf 'mall_gateway_adaptive_kafka_admitting{application="mall-gateway"} %s.0\n' "$admitting"
  local order_group=order-admission-v2-group source=seckill-kafka-durable-v1
  if [[ "$mode" == redis-kafka-durable && "$gateway_rolled" == true ]]; then
    if [[ "$metrics_case" != wrong-kafka-group ]]; then order_group=order-kafka-durable-v1-group; fi
    if [[ "$metrics_case" == wrong-source ]]; then source=seckill-admission-v2; fi
    printf 'mall_gateway_adaptive_kafka_source{topic="%s",group="%s"} 1.0\n' "$source" "$order_group"
  fi
  printf 'mall_gateway_delivery_ready{application="mall-gateway",stage="order",group="%s",} %s.0\n' "$order_group" "$primary_order"
  printf 'mall_gateway_delivery_ready{group="seckill-sold-counter-group",stage="sales"} %s\n' "$primary_sales"
  if [[ "$metrics_case" != single-only ]]; then
    printf 'mall_gateway_delivery_ready{stage="order",group="order-admission-v2-group-peer"} %s\n' "$peer_order"
    printf 'mall_gateway_delivery_ready{group="seckill-sold-counter-group-peer",stage="%s",} %s\n' "$peer_stage" "$peer_sales"
  fi
}

sleep() {
  mock_delay=$((mock_delay + $1))
  SECONDS=$((SECONDS + $1))
}

kubectl() {
  case "$*" in
    "-n mall get configmap mall-common-config --ignore-not-found "*)
      printf '%s' "$stored"
      ;;
    "-n mall get configmap mall-common-config -o "*)
      [[ "$*" == *'{.data.SECKILL_ADMISSION_MODE}'*'{.data}' ]] || return 2
      printf '%s\n{"SECKILL_ADMISSION_MODE":"%s","KAFKA_BOOTSTRAP":"%s"}' "${snapshot_mode:-$mode}" "$mode" "$broker"
      ;;
    "-n mall get deployment seckill-service-peer "*|"-n mall get deployment order-service-peer "*)
      [[ "$*" == *'mall/delivery'*'.spec.replicas}'* ]] || return 2
      case "$workloads:$5" in
        pair:*|only-sales:seckill-service-peer|only-orders:order-service-peer) printf 'peer|1' ;;
        retired:*) printf 'peer|0' ;;
        unmanaged:*) printf 'other|1' ;;
        absent:*|only-sales:*|only-orders:*) ;;
        *) return 2 ;;
      esac
      ;;
    "-n mall scale deployment/"*) printf "scale %s %s\n" "$4" "$5" ;;
    "-n mall annotate deployment mall-gateway "*) printf 'mark %s\n' "$6" ;;
    "-n mall get pods -l app in (order-service-peer,seckill-service-peer) "*)
      if [[ "$termination" == pending ]] || [[ "$termination" == slow && "$mock_delay" -lt 6 ]]; then
        printf '%s\n' pod/seckill-service-peer-terminating
      fi
      ;;
    "-n mall get pods -l app=order-service "*)
      [[ "$metrics_case" == no-order ]] || printf '%s\n' 'order-a|Running|True|' 'order-b|Running|True|'
      ;;
    "get --request-timeout=5s --raw /api/v1/namespaces/mall/pods/order-"*":8083/proxy/actuator/prometheus?includedNames="*)
      local order_width="$activity_partitions" topic_width=8 batch=1
      if [[ "$metrics_case" == order-width && "$4" == *order-b:* ]]; then order_width=4; fi
      if [[ "$metrics_case" == different-topic-width ]]; then topic_width=9; fi
      if [[ "$metrics_case" == no-batch ]]; then batch=0; fi
      printf 'mall_order_kafka_durable_activity_partitions %s.0\n' "$order_width"
      printf 'mall_order_kafka_durable_topic_partitions %s\n' "$topic_width"
      printf 'mall_order_kafka_durable_batch_redis_enabled %s.0\n' "$batch"
      printf 'mall_order_kafka_durable_segment_limit 16.0\n'
      ;;
    "-n mall get pods -l app=seckill-service "*)
      [[ "$metrics_case" == no-sale ]] || printf '%s\n' 'sale-a|Running|True|' 'sale-b|Running|True|' 'draining|Running|True|2026-12-01T00:00:00Z'
      ;;
    "get --request-timeout=5s --raw /api/v1/namespaces/mall/pods/sale-"*":8082/proxy/actuator/prometheus?includedNames="*)
      local isr=2 rf=3 protection=1 admitted=0 sale_width="$activity_partitions"
      if [[ "$metrics_case" == sale-width ]]; then sale_width=4; fi
      printf 'mall_seckill_kafka_durable_activity_partitions %s.0\n' "$sale_width"
      printf 'mall_seckill_kafka_durable_topic_partitions 8.0\n'
      if [[ "$accepting" == true ]]; then admitted=1; fi
      if [[ "$metrics_case" == low-isr && "$4" == *sale-b:* ]]; then isr=1; fi
      if [[ "$metrics_case" == low-replicas ]]; then rf=2; fi
      if [[ "$metrics_case" == unguarded || ( "$metrics_case" == bad-reopen && "$admitted" == 1 ) ]]; then protection=0; fi
      if [[ "$metrics_case" == unexpected-admission ]]; then admitted=1; fi
      printf 'mall_seckill_kafka_durable_protection_healthy{application="seckill"} %s.0\n' "$protection"
      printf 'mall_seckill_kafka_durable_protection_min_isr %s\n' "$isr"
      printf 'mall_seckill_kafka_durable_protection_min_rf %s\n' "$rf"
      printf 'mall_seckill_admission_backlog_healthy 1.0\n'
      printf 'mall_seckill_admission_backlog_enforcing 1.0\n'
      if [[ "$metrics_case" != missing-sample ]]; then
        printf 'mall_seckill_admission_backlog_admitting %s\n' "$admitted"
      fi
      ;;
    "-n mall get pods -l app=mall-gateway "*)
      if [[ "$metrics_case" == unready-gateway ]]; then printf '%s\n' 'gateway-c|Running|False|'; fi
      if [[ "$metrics_case" != no-gateway ]]; then
        printf '%s\n' 'gateway-a|Running|True|' 'gateway-b|Running|True|' 'draining|Running|True|2026-12-12T00:00:00Z'
      fi
      ;;
    "get --request-timeout=5s --raw /api/v1/namespaces/mall/pods/gateway-"*":8080/proxy/actuator/prometheus?includedNames="*)
      [[ "$4" == *mall_gateway_delivery_ready*mall_gateway_adaptive_kafka_sample_age_ms*mall_gateway_adaptive_kafka_admitting ]] || return 2
      gateway_metrics "$4"
      ;;
    "-n mall get deployment seckill-service "*)
      [[ "$*" == *'mall/admission-mode'*'SECKILL_ADMISSION_MODE'*'MALL_SECKILL_ADMISSION_ACCEPTING'*'.spec.replicas}'* ]] || return 2
      printf '%s' "$deployed"
      ;;
    "-n mall get deployment coupon-service "*)
      printf '%s' "$coupon_count"
      ;;
    "-n mall get deployment order-service "*)
      printf '%s' "$order_deployed"
      ;;
    "-n mall get deployment mall-gateway "*)
      printf '%s' "$gateway"
      ;;
    "-n mall get secret "*)
      printf '%s' fixture
      ;;
    "-n mall get pods -l app in (seckill-service,seckill-service-ha,seckill-service-peer) "*)
      [[ "$*" == *'MALL_SECKILL_ADMISSION_ACCEPTING'* ]] || return 2
      printf '%s' "$pods_before_switch"
      ;;
    "apply -f -")
      awk '
        /^kind: / { kind = $2 }
        /^  name: / && kind == "Deployment" { workload = $2; print "apply", workload }
        /^  replicas: / { print "replicas", workload, $2 }
        /^  minReadySeconds: / || /^      maxUnavailable: / || /^      maxSurge: / ||
            /^      terminationGracePeriodSeconds: / { print "roll", workload, $1, $2 }
        /^          (startup|readiness|liveness)Probe:/ { probe = $1 }
        /^              path: / { print "probe", workload, probe, $2 }
        /^                command: / { print "hook", workload, $2, $3 }
        /^        mall\// { gsub(/"/, "", $2); print "annotation", workload, $1, $2 }
        /^            - name: / { key = $3 }
        /^              value: / { gsub(/"/, "", $2); print "env", workload, key, $2 }
        /^  SECKILL_ADMISSION_MODE:/ { gsub(/"/, "", $2); print "mode", $2 }
        /^          image: / { print "image", $2 }
      '
      ;;
    "-n mall rollout status "*)
      [[ "$6" == "--timeout=20m" ]] || return 2
      printf 'wait %s\n' "$5"
      if [[ "$5" == "$blocked" ]]; then return 1; fi
      if [[ "$5" == deploy/mall-gateway ]]; then gateway_rolled=true; fi
      ;;
    "apply -f "*|"-n mall get pods -o wide") ;;
    *) printf 'Unexpected call %s\n' "$*" >&2; return 2 ;;
  esac
}

simulate() (
  stored="$1"
  deployed="$2"
  SECKILL_ADMISSION_MODE="$3"
  blocked="$4"
  gateway="${5:-}"
  MALL_SECKILL_ADMISSION_ACCEPTING="${6:-}"
  broker="${7:-broker-1}"
  snapshot_mode="${8:-}"
  pods_before_switch="${9-seckill-service|Running|false}"
  MALL_DELIVERY_PEERS="${10:-}"
  workloads="${11:-absent}"
  metrics_case="${12:-ok}"
  termination="${13:-gone}"
  order_deployed="${14:-}"
  MALL_SECKILL_KAFKA_DURABLE_ACTIVITY_PARTITIONS="${15:-}"
  coupon_count="${16:-}"
  mock_delay=0
  gateway_rolled=false
  MALL_DELIVERY_READY_TIMEOUT_SECONDS=10
  ROLLOUT_TIMEOUT=20m
  REGISTRY=test.local/mall
  TAG=qa
  source "$(dirname "$0")/deploy.sh"
)

expect_success() {
  result="$(simulate "$@" 2>&1)"
  if [[ $? != 0 ]]; then
    printf 'Unexpected deployment failure for %s\n%s\n' "$*" "$result" >&2
    exit 1
  fi
}

expect_failure() {
  local reason="$1"
  shift
  result="$(simulate "$@" 2>&1)"
  if [[ $? == 0 || "$result" != *"$reason"* ]]; then
    printf 'Expected deployment failure containing %s for %s\n%s\n' "$reason" "$*" "$result" >&2
    exit 1
  fi
}

expect_line() {
  if ! grep -Fxq "$1" <<<"$result"; then
    printf 'Missing line %s\n%s\n' "$1" "$result" >&2
    exit 1
  fi
}

expect_untouched() {
  if grep -qE '^(apply |mode )' <<<"$result"; then
    printf 'Unexpected changes before preflight completed\n%s\n' "$result" >&2
    exit 1
  fi
}

expected='apply seckill-service
wait deploy/seckill-service
apply order-service
wait deploy/order-service
apply coupon-service
wait deploy/coupon-service
apply mall-gateway
wait deploy/mall-gateway'
expect_success sql-durable '' '' ''
[[ "$(grep -E '^(apply |wait )' <<<"$result")" == "$expected" ]] || exit 1
[[ "$(grep -c '^image test.local/mall/.*:qa' <<<"$result")" == 4 ]] || exit 1
expect_line 'mode sql-durable'
digest="$(awk '$3 == "mall/common-config-sha256:" { print $4 }' <<<"$result" | sort -u)"
[[ "$digest" =~ ^[0-9a-f]{64}$ ]] || exit 1
for workload in seckill-service order-service coupon-service mall-gateway; do
  expect_line "roll $workload minReadySeconds: 10"
  expect_line "roll $workload maxUnavailable: 0"
  expect_line "roll $workload maxSurge: 1"
  expect_line "roll $workload terminationGracePeriodSeconds: 75"
  expect_line "hook $workload [\"/bin/sleep\", \"5\"]"
  expect_line "probe $workload startupProbe: /actuator/health/liveness"
  expect_line "probe $workload readinessProbe: /actuator/health/readiness"
  expect_line "probe $workload livenessProbe: /actuator/health/liveness"
  expect_line "annotation $workload mall/common-config-sha256: $digest"
done
expect_line 'env mall-gateway SPRING_CLOUD_LOADBALANCER_CONFIGURATIONS health-check'
expect_line 'env mall-gateway SPRING_CLOUD_LOADBALANCER_HEALTHCHECK_PATH_DEFAULT /actuator/health/readiness'
expect_line 'env mall-gateway SPRING_CLOUD_LOADBALANCER_HEALTHCHECK_REFETCHINSTANCES true'
expect_line 'env mall-gateway SPRING_CLOUD_LOADBALANCER_EAGERLOAD_CLIENTS mall-seckill-service,mall-order-service,mall-coupon-service,mall-seckill-query'
expect_success sql-durable 'sql-durable|||12' '' '' 'sql-durable|||2'
expect_line 'replicas seckill-service 12'
[[ "$(grep -c "mall/common-config-sha256: $digest" <<<"$result")" == 4 ]] || exit 1
expect_success sql-durable 'sql-durable|||12' '' '' 'sql-durable|||2' '' broker-2
[[ "$(grep -c 'mall/common-config-sha256:' <<<"$result")" == 4 ]] || exit 1
if grep -q "$digest" <<<"$result"; then exit 1; fi
expect_success '' '|sql-durable||4' '' ''
expect_line 'mode sql-durable'
expect_success '' '' '' ''
expect_line 'mode redis-sharded'
expect_success '' '' sql-durable ''
expect_line 'mode sql-durable'
expect_success '' '' '' '' '|sql-durable||2'
expect_line 'mode sql-durable'
expect_failure SECKILL_ADMISSION_MODE redis-sharded '|sql-durable||4' '' ''
expect_untouched
expect_failure SECKILL_ADMISSION_MODE '' '|sql-durable||4' '' '' '|redis-sharded||2'
expect_untouched
expect_failure SECKILL_ADMISSION_MODE sql-durable '' redis-sharded '' '|sql-durable||2'
expect_untouched
expect_failure MALL_SECKILL_ADMISSION_ACCEPTING redis-sharded 'redis-sharded|||4' sql-durable '' '' false
expect_untouched
expect_success redis-sharded 'redis-sharded|||4' '' '' '' false
expect_line 'env seckill-service MALL_SECKILL_ADMISSION_ACCEPTING false'
expect_line 'annotation seckill-service mall/admission-mode: redis-sharded'
expect_success redis-sharded 'redis-sharded||false|4' sql-durable '' 'redis-sharded|||2' false
[[ "$(grep -E '^(wait |mode )' <<<"$result" | head -1)" == 'wait deploy/seckill-service' ]] || exit 1
expect_line 'env seckill-service MALL_SECKILL_ADMISSION_ACCEPTING false'
expect_line 'annotation seckill-service mall/admission-mode: sql-durable'
expect_line 'annotation mall-gateway mall/admission-mode: sql-durable'
expect_failure 'wait deploy/seckill-service' redis-sharded 'redis-sharded||false|4' sql-durable deploy/seckill-service 'redis-sharded|||2' false
expect_untouched
for unconfirmed in '' 'seckill-service|Running|true' 'seckill-service|Running|' 'seckill-service-ha|Running|false'; do
  expect_failure MALL_SECKILL_ADMISSION_ACCEPTING redis-sharded 'redis-sharded||false|4' sql-durable '' 'redis-sharded|||2' false '' '' "$unconfirmed"
  expect_untouched
done
expect_failure MALL_SECKILL_ADMISSION_ACCEPTING redis-sharded 'redis-sharded||false|4' sql-durable '' '' false '' '' \
  $'seckill-service|Running|false\nseckill-service|Running|true'
expect_untouched
expect_failure MALL_SECKILL_ADMISSION_ACCEPTING sql-durable 'sql-durable||false|4' '' '' 'redis-sharded|||2' true
expect_untouched
expect_success sql-durable 'sql-durable||false|4' '' '' 'sql-durable|||2'
expect_line 'env seckill-service MALL_SECKILL_ADMISSION_ACCEPTING false'
expect_failure 'wait deploy/mall-gateway' sql-durable 'sql-durable||false|4' '' deploy/mall-gateway 'sql-durable|||2' true
expect_untouched
expect_success sql-durable 'sql-durable||false|4' '' '' 'sql-durable|||2' true
expect_line 'env seckill-service MALL_SECKILL_ADMISSION_ACCEPTING true'
expect_failure SECKILL_ADMISSION_MODE sql-durable '' '' '' '' '' broker-1 redis-sharded
if grep -q '^apply ' <<<"$result"; then exit 1; fi
expect_failure 'wait deploy/seckill-service' sql-durable '' '' deploy/seckill-service
if grep -q '^apply order-service' <<<"$result"; then exit 1; fi
expect_success sql-durable "" "" "" "" "" "" "" "" true
expect_line 'replicas seckill-service-peer 1'
expect_line 'replicas order-service-peer 1'
expect_line 'wait deploy/seckill-service-peer'
expect_line 'wait deploy/order-service-peer'
expect_line 'env seckill-service-peer MALL_SECKILL_ADMISSION_ACCEPTING false'
expect_line 'env order-service-peer MALL_KAFKA_HOT_PEER true'
expect_line 'env order-service SPRING_KAFKA_LISTENER_CONCURRENCY 3'
expect_line 'env seckill-service SPRING_KAFKA_LISTENER_CONCURRENCY 2'
expect_line 'env order-service-peer SPRING_KAFKA_LISTENER_CONCURRENCY 4'
expect_line 'env seckill-service-peer SPRING_KAFKA_LISTENER_CONCURRENCY 4'
expect_line 'env seckill-service-peer SPRING_CLOUD_NACOS_DISCOVERY_REGISTER_ENABLED false'
expect_line 'env mall-gateway GATEWAY_ADAPTIVE_KAFKA_PEER_ENABLED true'
expect_line '消费组交接已核验 both'
expect_line 'mark mall/delivery-verified=true'

expect_success sql-durable "" "" "" 'sql-durable|||2|true|true' "" "" "" "" "" pair no-proxy
expect_line 'wait deploy/order-service-peer'
if grep -q '消费组交接' <<<"$result"; then exit 1; fi
expect_success sql-durable "" "" "" 'sql-durable|||2|false' "" "" "" "" "" absent no-proxy
if grep -q '消费组交接' <<<"$result"; then exit 1; fi
expect_failure 'requires sql-durable' redis-sharded "" "" "" "" "" "" "" "" true
expect_untouched
expect_failure 'mall/delivery=peer' sql-durable "" "" "" "" "" "" "" "" true unmanaged
expect_untouched

expect_success sql-durable "" "" "" 'sql-durable|||2|true' "" "" "" "" "" pair retry
expect_line 'mark mall/delivery-verified=true'
for bad in stale unknown nan stopped missing-age single-only wrong-stage peer-order-down peer-sales-down one-fresh no-gateway no-proxy; do
  expect_failure '消费组交接超时 both' sql-durable "" "" "" 'sql-durable|||2|true' "" "" "" "" "" pair "$bad"
  if grep -qE '^(mark mall/delivery-verified=true|scale )' <<<"$result"; then exit 1; fi
done

for bad in primary-order-down primary-sales-down partial-gateway stale no-proxy; do
  expect_failure '消费组交接超时 primary' sql-durable "" "" "" 'sql-durable|||2|true|true' "" "" "" "" false pair "$bad"
  if grep -qE '^(apply mall-gateway|scale |mark )' <<<"$result"; then exit 1; fi
done
expect_failure '消费组交接超时 primary' sql-durable "" "" "" 'sql-durable|||2|true|true' "" "" "" "" false pair primary-after-rollout
expect_line 'wait deploy/mall-gateway'
if grep -q '^scale ' <<<"$result"; then exit 1; fi
expect_success sql-durable "" "" "" 'sql-durable|||2|true|true' "" "" "" "" false pair
expected_handoff='消费组交接已核验 primary
mark mall/delivery-verified=false
apply mall-gateway
wait deploy/mall-gateway
消费组交接已核验 primary
scale deployment/order-service-peer --replicas=0
scale deployment/seckill-service-peer --replicas=0'
[[ "$(grep -E '^(消费组交接|mark |apply mall-gateway|wait deploy/mall-gateway|scale )' <<<"$result")" == "$expected_handoff" ]] || exit 1

expect_success sql-durable "" "" "" 'sql-durable|||2|false' "" "" "" "" "" only-sales single-only
expect_line '消费组交接已核验 primary'
expect_line 'scale deployment/seckill-service-peer --replicas=0'
if grep -q '^scale deployment/order-service-peer' <<<"$result"; then exit 1; fi
expect_failure '消费组交接超时 primary' sql-durable "" "" "" 'sql-durable|||2|false' "" "" "" "" "" only-orders no-proxy
if grep -q '^scale ' <<<"$result"; then exit 1; fi
expect_failure '旧 peer Pod 仍未退出' sql-durable "" "" "" 'sql-durable|||2|false' "" "" "" "" "" retired no-proxy pending

drained='seckill-service|Running|false'
expect_success sql-durable 'sql-durable||false|4' sql-durable "" 'redis-sharded|||2|false' false "" "" "$drained" "" only-sales sql-after-gateway
expect_line 'scale deployment/seckill-service-peer --replicas=0'
expect_success sql-durable 'sql-durable||false|4' sql-durable "" 'redis-sharded|||2|false' false "" "" "$drained" true only-sales sql-after-gateway
expect_line 'mark mall/delivery-verified=true'
if grep -q '^scale ' <<<"$result"; then exit 1; fi
expect_failure '消费组交接超时 both' sql-durable 'sql-durable||false|4' "" "" 'sql-durable|||2|true' true "" "" "$drained" "" pair peer-sales-down
if grep -q 'MALL_SECKILL_ADMISSION_ACCEPTING true' <<<"$result"; then exit 1; fi
expect_success sql-durable 'sql-durable||false|4' "" "" 'sql-durable|||2|true' true "" "" "$drained" "" pair
expected_resume='env seckill-service MALL_SECKILL_ADMISSION_ACCEPTING false
消费组交接已核验 both
env seckill-service MALL_SECKILL_ADMISSION_ACCEPTING true
消费组交接已核验 both
mark mall/delivery-verified=true'
[[ "$(grep -E '^(消费组交接|env seckill-service MALL_SECKILL_ADMISSION_ACCEPTING|mark )' <<<"$result")" == "$expected_resume" ]] || exit 1
expect_failure '消费组交接超时 primary' sql-durable 'sql-durable||false|4' redis-sharded "" 'sql-durable|||2|true|true' false "" "" "$drained" false pair primary-sales-down
expect_untouched
if grep -q '^scale ' <<<"$result"; then exit 1; fi
expect_failure '旧 peer Pod 仍未退出' sql-durable 'sql-durable||false|4' redis-sharded "" 'sql-durable|||2|false' false "" "" "$drained" "" only-sales ok pending
expect_line 'scale deployment/seckill-service-peer --replicas=0'
expect_untouched
expect_success sql-durable 'sql-durable||false|4' redis-sharded "" 'sql-durable|||2|true|true' false "" "" "$drained" false pair single-only slow
expected_switch='消费组交接已核验 primary
scale deployment/order-service-peer --replicas=0
scale deployment/seckill-service-peer --replicas=0
mode redis-sharded'
[[ "$(grep -E '^(消费组交接|scale |mode )' <<<"$result")" == "$expected_switch" ]] || exit 1
expect_failure 'MALL_SECKILL_ADMISSION_ACCEPTING' '' '' redis-kafka-durable '' '' '' '' '' '' false absent ok gone '' 8
if grep -q 'MALL_SECKILL_ADMISSION_ACCEPTING true' <<<"$result"; then exit 1; fi
expect_success redis-kafka-durable 'redis-kafka-durable||true|17|8' '' '' 'redis-kafka-durable|||10' '' '' '' '' false absent ok gone 'redis-kafka-durable|||11|8' 8 12
expect_line 'replicas mall-gateway 10'
expect_line 'replicas seckill-service 17'
expect_line 'replicas order-service 11'
expect_line 'replicas coupon-service 12'
expect_failure '无法核实当前服务副本数' redis-kafka-durable 'redis-kafka-durable||true|17|8' '' '' 'redis-kafka-durable|||10' '' '' '' '' false absent ok gone 'redis-kafka-durable|||11|8' 8 unknown
expect_untouched
expect_success '' '' redis-kafka-durable '' '' '' '' '' "$drained" false absent ok gone '' 8
expect_line 'mode redis-kafka-durable'
expect_line 'annotation order-service mall/admission-mode: redis-kafka-durable'
expect_line 'env order-service MALL_SECKILL_KAFKA_DURABLE_ACTIVITY_PARTITIONS 8'
expect_line 'env seckill-service MALL_SECKILL_KAFKA_DURABLE_ACTIVITY_PARTITIONS 8'
expect_line 'env order-service MALL_ORDER_KAFKA_DURABLE_BATCH_ENABLED true'
expect_line 'env order-service MALL_ORDER_KAFKA_DURABLE_BATCH_REDIS true'
kafka_start='apply order-service
wait deploy/order-service
apply coupon-service
wait deploy/coupon-service
apply seckill-service
env seckill-service MALL_SECKILL_ADMISSION_ACCEPTING false
wait deploy/seckill-service
apply mall-gateway
wait deploy/mall-gateway
消费组交接已核验 kafka
apply seckill-service
env seckill-service MALL_SECKILL_ADMISSION_ACCEPTING true
wait deploy/seckill-service
消费组交接已核验 kafka'
[[ "$(grep -E '^(apply |wait |env seckill-service MALL_SECKILL_ADMISSION_ACCEPTING|消费组交接)' <<<"$result")" == "$kafka_start" ]] || exit 1
for bad in no-proxy wrong-kafka-group wrong-source low-isr low-replicas unguarded missing-sample no-sale unexpected-admission stale primary-sales-down order-width sale-width different-topic-width no-batch no-order unready-gateway; do
  expect_failure '消费组交接超时 kafka' '' '' redis-kafka-durable '' '' '' '' '' '' false absent "$bad"
  expect_line 'env seckill-service MALL_SECKILL_ADMISSION_ACCEPTING false'
  if grep -q 'MALL_SECKILL_ADMISSION_ACCEPTING true' <<<"$result"; then exit 1; fi
done
expect_failure '消费组交接超时 kafka' '' '' redis-kafka-durable '' '' '' '' '' "$drained" false absent bad-reopen
[[ "$(grep 'env seckill-service MALL_SECKILL_ADMISSION_ACCEPTING' <<<"$result" | awk '{print $NF}' | paste -sd , -)" == 'false,true,false' ]] || exit 1
expect_failure 'requires sql-durable' '' '' redis-kafka-durable '' '' '' '' '' '' true
expect_untouched
expect_failure 'MALL_SECKILL_KAFKA_DURABLE_ACTIVITY_PARTITIONS' '' '' redis-kafka-durable '' '' '' '' '' '' false absent ok gone '' 3
expect_untouched
expect_failure 'SECKILL_ADMISSION_MODE' redis-kafka-durable 'redis-kafka-durable||true|4|8' '' '' 'redis-kafka-durable|||2' '' '' '' '' false absent ok gone '|sql-durable||3|8'
expect_untouched
expect_failure 'MALL_SECKILL_ADMISSION_ACCEPTING' redis-kafka-durable 'redis-kafka-durable||true|4|1' redis-kafka-durable '' 'redis-kafka-durable|||2' false '' '' '' false absent ok gone 'redis-kafka-durable|||3|1' 8
expect_untouched
expect_success redis-kafka-durable 'redis-kafka-durable||false|4|1' redis-kafka-durable '' 'redis-kafka-durable|||2' false '' '' "$drained" false absent ok gone 'redis-kafka-durable|||3|1' 4
expect_line 'env order-service MALL_SECKILL_KAFKA_DURABLE_ACTIVITY_PARTITIONS 4'
if grep -q 'MALL_SECKILL_ADMISSION_ACCEPTING true' <<<"$result"; then exit 1; fi
expect_success redis-kafka-durable 'redis-kafka-durable||true|4|8' '' '' 'redis-kafka-durable|||2' false '' '' '' false absent unguarded gone 'redis-kafka-durable|||3|8'
expect_line 'env seckill-service MALL_SECKILL_ADMISSION_ACCEPTING false'
[[ "$(grep '^apply ' <<<"$result" | head -1)" == 'apply seckill-service' ]] || exit 1
expect_success redis-kafka-durable 'redis-kafka-durable||false|4|8' '' '' 'redis-kafka-durable|||2' true '' '' "$drained" false absent ok gone 'redis-kafka-durable|||3|8'
expect_line 'env order-service MALL_SECKILL_KAFKA_DURABLE_ACTIVITY_PARTITIONS 8'
expect_line 'env seckill-service MALL_SECKILL_ADMISSION_ACCEPTING true'
expect_success sql-durable 'sql-durable||false|4' redis-kafka-durable '' 'sql-durable|||2|true|true' false '' '' "$drained" false pair ok gone 'sql-durable|||3' 2
expect_line '消费组交接已核验 primary'
expect_line 'scale deployment/order-service-peer --replicas=0'
expect_line 'env seckill-service MALL_SECKILL_KAFKA_DURABLE_ACTIVITY_PARTITIONS 2'
if grep -q 'MALL_SECKILL_ADMISSION_ACCEPTING true' <<<"$result"; then exit 1; fi
printf '%s\n' 'Deployment mode, drain, configuration digest, readiness, rollout order, peer handoff and failure isolation verified'
