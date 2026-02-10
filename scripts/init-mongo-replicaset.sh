#!/bin/bash
# Inicializa el MongoDB Replica Set después de que los contenedores estén corriendo
# Ejecutar UNA VEZ después del primer docker-compose up

set -e

echo "Esperando que MongoDB primary esté listo..."
sleep 10

echo "Inicializando replica set..."
docker compose exec mongo-primary mongosh -u admin -p "$MONGO_ROOT_PASSWORD" --authenticationDatabase admin --eval '
rs.initiate({
  _id: "rs0",
  members: [
    { _id: 0, host: "mongo-primary:27017", priority: 2 },
    { _id: 1, host: "mongo-secondary:27017", priority: 1 },
    { _id: 2, host: "mongo-arbiter:27017", arbiterOnly: true }
  ]
})
'

echo "Esperando que el replica set se estabilice..."
sleep 5

echo "Estado del replica set:"
docker compose exec mongo-primary mongosh -u admin -p "$MONGO_ROOT_PASSWORD" --authenticationDatabase admin --eval 'rs.status()'

echo "Replica set inicializado correctamente."
