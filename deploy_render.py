#!/usr/bin/env python3
"""Deploy NEXUS Emote API to Render"""
import json, requests, sys

# 👇 Set these as environment variables or edit before running
RENDER_TOKEN = "YOUR_RENDER_TOKEN"
GITHUB_TOKEN = "YOUR_GITHUB_TOKEN"
OWNER_ID = "YOUR_OWNER_ID"
REPO_URL = "https://github.com/rafetnoob731-coder/nexus-emote"

headers = {"Authorization": f"Bearer {RENDER_TOKEN}"}

# Step 1: List existing services
print("=== Checking existing services ===")
resp = requests.get("https://api.render.com/v1/services", headers=headers)
resp.raise_for_status()
services = resp.json()
print(f"Found {len(services)} services:")
for s in services:
    name = s.get("service", {}).get("name", s.get("name", "?"))
    sid = s.get("service", {}).get("id", s.get("id", "?"))
    type_ = s.get("service", {}).get("type", s.get("type", "?"))
    print(f"  [{type_}] {name} (id={sid})")

# Check if our service already exists
existing = [s for s in services if s.get("name", "").lower() == "nexus-emote-api"]
if existing:
    svc = existing[0]
    print(f"\n✅ Service 'nexus-emote-api' already exists!")
    print(f"   ID: {svc.get('id', '?')}")
    print(f"   Dashboard: https://dashboard.render.com/web/{svc.get('id', '')}")
    sys.exit(0)

# Step 2: Create the service
print("\n=== Creating service on Render ===")
payload = {
    "type": "web_service",
    "name": "nexus-emote-api",
    "ownerId": OWNER_ID,
    "repo": REPO_URL,
    "autoDeploy": True,
    "branch": "main",
    "serviceDetails": {
        "runtime": "python",
        "env": "python",
        "buildCommand": "pip install -r requirements.txt",
        "startCommand": "python3 api_server.py",
        "healthCheckPath": "/health",
        "plan": "free",
        "region": "singapore",
        "numInstances": 1,
        "envVars": [
            {"key": "PORT", "value": "10000"},
            {"key": "HOST", "value": "0.0.0.0"}
        ]
    }
}

print("Sending payload...")
print(json.dumps(payload, indent=2)[:300])

resp = requests.post("https://api.render.com/v1/services", json=payload, headers=headers)
print(f"\nStatus: {resp.status_code}")
print(f"Response: {resp.text[:500]}")

if resp.status_code == 201:
    data = resp.json()
    print(f"\n✅ Service created successfully!")
    print(f"   ID: {data.get('id', '?')}")
    print(f"   Name: {data.get('name', '?')}")
    print(f"   Dashboard: https://dashboard.render.com/web/{data.get('id', '')}")
elif resp.status_code == 400:
    print(f"\n⚠️ Service might need manual setup.")
    print(f"   Go to: https://dashboard.render.com/blueprint")
    print(f"   Connect: {REPO_URL}")
    print(f"   The render.yaml file is already in the repo.")
else:
    print(f"\n❌ Unexpected response")
