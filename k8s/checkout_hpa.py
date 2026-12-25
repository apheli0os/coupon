import argparse
import json
import sys

MINIMUM = {"mall-gateway": 2, "coupon-service": 2, "order-service": 3}
POOLS = {"coupon-service": 20, "order-service": 32, "seckill-service": 32}
SECKILL_MAX = 30
SURGE = 1
SLOTS = 1024


def positive_number(number):
    return type(number) is int and number > 0


def deployment_capacity(maximums, mysql_budget, pools, seckill_max):
    if set(maximums) != set(MINIMUM) or set(pools) != set(POOLS):
        raise ValueError("Specify all managed workloads and connection pools")
    if not positive_number(mysql_budget) or not all(positive_number(v) for v in pools.values()):
        raise ValueError("Specify positive pool limits and a positive net connection budget")
    if not positive_number(seckill_max) or seckill_max < SECKILL_MAX:
        raise ValueError("Account for the existing seckill autoscaler maximum")
    if any(not positive_number(v) or v < MINIMUM[service] or v > 2147483647 for service, v in maximums.items()):
        raise ValueError("Maximum replicas must cover the default ready replicas")
    dependencies = {**maximums, "seckill-service": seckill_max}
    if any(dependencies[app] + SURGE > SLOTS for app in pools):
        raise ValueError("Worker leases cannot cover the requested surge")
    connections = {app: (dependencies[app] + SURGE) * size for app, size in pools.items()}
    total = sum(connections.values())
    if total > mysql_budget:
        raise ValueError(f"Deployment pools require {total} connections with surge, budget is {mysql_budget}")
    return connections


def autoscaler(service, maximum):
    target = dict(apiVersion="apps/v1", kind="Deployment", name=service)
    metric = dict(type="Resource", resource=dict(name="cpu", target=dict(type="Utilization", averageUtilization=60)))
    up = dict(stabilizationWindowSeconds=0, selectPolicy="Min",
              policies=[dict(type="Pods", value=2, periodSeconds=60), dict(type="Percent", value=100, periodSeconds=60)])
    down = dict(stabilizationWindowSeconds=300, policies=[dict(type="Pods", value=1, periodSeconds=60)])
    return dict(apiVersion="autoscaling/v2", kind="HorizontalPodAutoscaler",
                metadata=dict(name=service + "-hpa", namespace="mall"),
                spec=dict(scaleTargetRef=target, minReplicas=MINIMUM[service], maxReplicas=maximum,
                          metrics=[metric], behavior=dict(scaleUp=up, scaleDown=down)))


def render(maximums, mysql_budget, pools=POOLS, seckill_max=SECKILL_MAX):
    allocation = deployment_capacity(maximums, mysql_budget, pools, seckill_max)
    resources = [autoscaler(name, maximums[name]) for name in MINIMUM]
    return dict(apiVersion="v1", kind="List", items=resources), allocation


def main():
    parser = argparse.ArgumentParser(description="Render optional checkout HPAs for the shared MySQL deployment")
    parser.add_argument("--mysql-budget", type=int, required=True,
                        help="Net pooled connections after operations, peers and termination headroom")
    parser.add_argument("--seckill-max", type=int, default=SECKILL_MAX)
    for service in MINIMUM:
        parser.add_argument("--" + service + "-max", type=int, required=True)
    for service, default in POOLS.items():
        parser.add_argument("--" + service + "-pool", type=int, default=default)
    args = vars(parser.parse_args())
    maxima = {app: args[app.replace("-", "_") + "_max"] for app in MINIMUM}
    pools = {app: args[app.replace("-", "_") + "_pool"] for app in POOLS}
    try:
        manifest, allocation = render(maxima, args["mysql_budget"], pools, args["seckill_max"])
    except ValueError as error:
        parser.error(str(error))
    print(json.dumps(dict(connections=allocation, total=sum(allocation.values()))), file=sys.stderr)
    print(json.dumps(manifest, indent=2))


if __name__ == "__main__":
    main()
