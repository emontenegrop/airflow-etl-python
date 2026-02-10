#!/bin/bash
# Genera el keyfile requerido para autenticación del MongoDB Replica Set
# Ejecutar UNA VEZ antes del primer docker-compose up

set -e

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"
KEYFILE_PATH="$PROJECT_DIR/mongo-keyfile"

echo "Generando mongo-keyfile para replica set..."

openssl rand -base64 756 > "$KEYFILE_PATH"
chmod 400 "$KEYFILE_PATH"

echo "mongo-keyfile creado en: $KEYFILE_PATH"
echo "Permisos configurados: 400 (solo lectura para owner)"
