"""
Activity 3.1 / 3.2: read key application details from the Prefect Cloud REST API
and print them: flows, deployments, recent runs, artifacts
and logs. Uses the API URL and key saved by `prefect cloud login`.

    python api/app_details.py
"""

import json
import os

import httpx


def _settings():
    url = os.getenv("PREFECT_API_URL")
    key = os.getenv("PREFECT_API_KEY")
    if not (url and key):
        from prefect.settings import PREFECT_API_KEY, PREFECT_API_URL

        url, key = url or PREFECT_API_URL.value(), key or PREFECT_API_KEY.value()
    if not (url and key):
        raise SystemExit("Run `prefect cloud login` first (or set PREFECT_API_URL/KEY).")
    return url.rstrip("/"), key


def main():
    base, key = _settings()
    client = httpx.Client(base_url=base, headers={"Authorization": f"Bearer {key}"},
                          timeout=30)

    def post(path, body):
        resp = client.post(path, json=body)
        print(f"POST {path} -> HTTP {resp.status_code}")
        resp.raise_for_status()
        return resp.json()

    flows = post("/flows/filter", {"limit": 10})
    deployments = post("/deployments/filter", {"limit": 10})
    # only runs that have actually run (Prefect also queues future SCHEDULED runs)
    runs = post("/flow_runs/filter", {
        "limit": 10, "sort": "START_TIME_DESC",
        "flow_runs": {"state": {"type": {"any_": ["COMPLETED", "FAILED", "RUNNING"]}}}})
    artifacts = post("/artifacts/filter", {"limit": 5, "sort": "CREATED_DESC"})
    logs = post("/logs/filter", {"limit": 5, "sort": "TIMESTAMP_DESC"})

    print("\n1. Flows")
    for f in flows:
        print(f"   - {f['name']}  (id {f['id']}, created {f['created']})")

    print("\n2. Deployments")
    for d in deployments:
        sched = [s.get("schedule", {}) for s in d.get("schedules", [])]
        print(f"   - {d['name']}  status={d.get('status')}  pool={d.get('work_pool_name')}"
              f"  schedule={json.dumps(sched)}")

    print("\n3. Recent flow runs (finished or running)")
    for r in runs:
        print(f"   - {r['name']}  state={r.get('state_type')}  "
              f"start={r.get('start_time')}  duration={round(r.get('total_run_time') or 0, 1)}s")

    print("\n4. Latest artifacts")
    for a in artifacts:
        print(f"   - {a.get('key')}  type={a.get('type')}  created={a.get('created')}")

    print("\n5. Latest log lines")
    for line in logs:
        print(f"   - {line.get('timestamp')}  {line.get('message', '')[:100]}")


if __name__ == "__main__":
    main()
