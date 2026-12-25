import json
import re
import subprocess
import sys
import unittest
from pathlib import Path

from checkout_hpa import MINIMUM, POOLS, SECKILL_MAX, SLOTS, SURGE, render

HOME = Path(__file__).resolve().parent
MAXIMUMS = {"mall-gateway": 6, "coupon-service": 4, "order-service": 6}


class CheckoutAutoscalingTest(unittest.TestCase):
    def test_pool_and_replica_defaults_track_the_deployment(self):
        manifests = [p.read_text(encoding="utf8") for p in (HOME / "deployments.yaml", HOME / "gateway.yaml")]
        for name, minimum in MINIMUM.items():
            selected = [doc for text in manifests for doc in text.split("---")
                        if "kind: Deployment" in doc and f"  name: {name}\n" in doc]
            self.assertEqual(1, len(selected))
            self.assertIn(f"  replicas: {minimum}\n", selected[0])
            self.assertIn(f"      maxSurge: {SURGE}\n", selected[0])
        hpa = (HOME / "services-hpa-ingress.yaml").read_text(encoding="utf8")
        self.assertIn(f"  maxReplicas: {SECKILL_MAX}\n", hpa)
        for app, pool in POOLS.items():
            config = HOME.parent / ("mall-" + app) / "src/main/resources/application.yml"
            self.assertIn("maximum-pool-size: ${DB_POOL_MAX:" + str(pool) + "}", config.read_text(encoding="utf8"))
        identifiers = next((HOME.parent / "mall-common/src/main/java").rglob("IdGenerator.java"))
        self.assertRegex(identifiers.read_text(encoding="utf8"), re.compile(r"MAX_SLOT\s*=\s*" + str(SLOTS) + ";"))

    def test_limits_include_surge_and_the_existing_sale_hpa(self):
        manifest, allocation = render(MAXIMUMS, 1316)
        self.assertEqual({"coupon-service": 100, "order-service": 224, "seckill-service": 992}, allocation)
        self.assertEqual(3, len(manifest["items"]))
        for item in manifest["items"]:
            spec = item["spec"]
            name = spec["scaleTargetRef"]["name"]
            self.assertEqual(MINIMUM[name], spec["minReplicas"])
            self.assertEqual(MAXIMUMS[name], spec["maxReplicas"])
            self.assertEqual("mall", item["metadata"]["namespace"])
            self.assertEqual("autoscaling/v2", item["apiVersion"])
            self.assertEqual(300, spec["behavior"]["scaleDown"]["stabilizationWindowSeconds"])
        with self.assertRaises(ValueError):
            render(MAXIMUMS, 1315)
        with self.assertRaises(ValueError):
            render(MAXIMUMS, 1316, seckill_max=40)
        with self.assertRaises(ValueError):
            render(MAXIMUMS, 1316, POOLS | {"order-service": 33})

    def test_rejects_underprovisioning_and_missing_or_invalid_inputs(self):
        for patch in [{"order-service": 2}, {"coupon-service": 1024}, {"mall-gateway": 0},
                      {"order-service": True}, {"other": 1}]:
            with self.assertRaises(ValueError):
                render(MAXIMUMS | patch, 100000)
        with self.assertRaises(ValueError):
            render(MAXIMUMS, 100000, seckill_max=2)
        with self.assertRaises(ValueError):
            render(MAXIMUMS, 100000, POOLS | {"coupon-service": 0})

    def test_invalid_budget_produces_no_partial_manifest(self):
        args = [sys.executable, "-B", str(HOME / "checkout_hpa.py"), "--mall-gateway-max", "6",
                "--order-service-max", "6", "--coupon-service-max", "4", "--mysql-budget"]
        failed = subprocess.run(args + ["1315"], capture_output=True, text=True)
        self.assertNotEqual(0, failed.returncode)
        self.assertEqual("", failed.stdout)
        passed = subprocess.run(args + ["1316"], capture_output=True, text=True, check=True)
        self.assertEqual(1316, json.loads(passed.stderr)["total"])
        self.assertEqual("List", json.loads(passed.stdout)["kind"])
