#!/usr/bin/env bash
set -euo pipefail

curl -s http://localhost:5000/api/v1/health
curl -s http://localhost:5000/api/v1/sensors
curl -s http://localhost:5000/api/v1/sensors/temperature/latest
curl -s "http://localhost:5000/api/v1/sensors/temperature/stats?days=7"
curl -s "http://localhost:5000/api/v1/anomalies?sensor=temperature&limit=5"
curl -s -X POST http://localhost:5000/api/v1/readings \
  -H "Content-Type: application/json" \
  -d '{"sensor":"temperature","value":38.5,"source":"curl-test"}'
