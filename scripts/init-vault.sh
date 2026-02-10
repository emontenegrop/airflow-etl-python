#!/bin/bash
# Inicializa Vault en modo producción (file storage)
# Ejecutar UNA VEZ después del primer docker-compose up

set -e

echo "Esperando que Vault esté listo..."
sleep 5

# Inicializar Vault (genera unseal keys y root token)
echo "Inicializando Vault..."
INIT_OUTPUT=$(docker compose exec vault vault operator init -key-shares=3 -key-threshold=2 -format=json)

echo "$INIT_OUTPUT" > vault-init-keys.json
echo "IMPORTANTE: Las claves de Vault se guardaron en vault-init-keys.json"
echo "MOVER ESTE ARCHIVO A UN LUGAR SEGURO INMEDIATAMENTE"
echo ""

# Extraer unseal keys
UNSEAL_KEY_1=$(echo "$INIT_OUTPUT" | grep -o '"unseal_keys_b64":\[.*\]' | cut -d'"' -f4)
UNSEAL_KEY_2=$(echo "$INIT_OUTPUT" | grep -o '"unseal_keys_b64":\[.*\]' | cut -d'"' -f6)
ROOT_TOKEN=$(echo "$INIT_OUTPUT" | grep -o '"root_token":"[^"]*"' | cut -d'"' -f4)

# Unseal Vault
echo "Desbloqueando Vault..."
docker compose exec vault vault operator unseal "$UNSEAL_KEY_1"
docker compose exec vault vault operator unseal "$UNSEAL_KEY_2"

# Habilitar KV v2 secrets engine para Airflow
echo "Configurando secrets engine..."
docker compose exec -e VAULT_TOKEN="$ROOT_TOKEN" vault vault secrets enable -path=airflow kv-v2

echo ""
echo "==================================="
echo "Vault inicializado correctamente"
echo "Root Token: $ROOT_TOKEN"
echo "ACTUALIZAR .env.prod con el nuevo VAULT_TOKEN"
echo "==================================="
