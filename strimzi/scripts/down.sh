#!/usr/bin/env bash
# Elimina el cluster kind entero (operador, Kafka, PVCs y datos).
# Uso: ./strimzi/scripts/down.sh
set -euo pipefail

kind delete cluster --name kafka-lab
