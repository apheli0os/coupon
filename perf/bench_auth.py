import argparse
import json
import os
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor


def issue_token(base_url: str, user_id: int, role: str = "USER") -> str:
    query = urllib.parse.urlencode({"userId": user_id, "role": role})
    url = f"{base_url.rstrip('/')}/api/auth/token?{query}"
    request = urllib.request.Request(url)
    if role.upper() == "ADMIN":
        key = os.environ.get("MALL_DEMO_ADMIN_KEY")
        if not key:
            raise ValueError("签发演示管理员需要 MALL_DEMO_ADMIN_KEY")
        request.add_header("X-Demo-Admin-Key", key)
    with urllib.request.urlopen(request, timeout=15) as response:
        result = json.load(response)
    token = result.get("data")
    if result.get("code") != 0 or not isinstance(token, str) or not token.strip():
        raise ValueError(f"开发签发接口未返回 JWT，userId={user_id}")
    return token


def prepare_tokens(base_url: str, first_user: int, count: int):
    if count <= 0:
        raise ValueError("测试身份数量必须大于零")
    with ThreadPoolExecutor(max_workers=4) as pool:
        for offset in range(0, count, 256):
            users = range(first_user + offset, first_user + min(offset + 256, count))
            yield from pool.map(lambda uid: issue_token(base_url, uid), users)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--auth-base", default="http://localhost:8080")
    parser.add_argument("--uid-base", type=int, default=2000000)
    parser.add_argument("--count", type=int, required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    with open(args.output, "x", encoding="utf-8", newline="\n",
              opener=lambda path, flags: os.open(path, flags, 0o600)) as output:
        for token in prepare_tokens(args.auth_base, args.uid_base, args.count):
            output.write(token + "\n")
