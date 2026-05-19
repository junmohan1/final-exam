#!/bin/bash
# AeroSense API — curl test commands (run inside kafka1 container)
# Usage: docker exec kafka1 sh /tmp/test_curl_clean.sh

echo "=== 1. Health Check ==="
curl -s http://127.0.0.1:5000/api/v1/health
echo ""

echo "=== 2. List Sensors ==="
curl -s http://127.0.0.1:5000/api/v1/sensors
echo ""

echo "=== 3. Latest Temperature ==="
curl -s --max-time 10 http://127.0.0.1:5000/api/v1/sensors/temperature/latest
echo ""

echo "=== 4. Temperature Stats ==="
curl -s "http://127.0.0.1:5000/api/v1/sensors/temperature/stats?days=3"
echo ""

echo "=== 5. Temperature Anomalies ==="
curl -s "http://127.0.0.1:5000/api/v1/anomalies?sensor=temperature&limit=5"
echo ""

echo "=== 6. POST Reading ==="
curl -s -X POST http://127.0.0.1:5000/api/v1/readings \
  -H "Content-Type: application/json" \
  -d '{"sensor":"temperature","value":25.5,"unit":"C","source":"test"}'
echo ""