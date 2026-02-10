storage "file" {
  path = "/vault/data"
}

listener "tcp" {
  address     = "0.0.0.0:8200"
  tls_disable = 1
}

api_addr = "http://vault:8200"

ui = true

# Logging para auditoría
log_level = "info"

# Tiempo máximo de lease para secretos
default_lease_ttl = "24h"
max_lease_ttl     = "720h"
