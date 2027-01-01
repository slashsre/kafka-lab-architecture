#!/usr/bin/env bash
# Borra el cluster kind del lab de migración (todo: operador, Kafka, datos).
set -euo pipefail
kind delete cluster --name kafka-mig
