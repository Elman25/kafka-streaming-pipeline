#!/usr/bin/env bash
# Throughput benchmark: replay 200k events as fast as possible, read consumer's IDLE summary.
set -euo pipefail
docker compose down -v
SPEED=0 EVENTS=${EVENTS:-200000} docker compose up -d --build
docker compose logs -f consumer | grep -m1 "IDLE"
