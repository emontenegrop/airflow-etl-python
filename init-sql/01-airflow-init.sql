-- ============================================================
-- Hardening de seguridad para base de datos de Airflow
-- ============================================================

-- Revocar permisos públicos
REVOKE ALL ON DATABASE airflow FROM PUBLIC;
REVOKE ALL ON SCHEMA public FROM PUBLIC;

-- Crear rol de solo lectura para monitoreo (password via Vault en producción)
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'airflow_readonly') THEN
        CREATE ROLE airflow_readonly WITH LOGIN;
    END IF;
END
$$;

GRANT CONNECT ON DATABASE airflow TO airflow_readonly;
GRANT USAGE ON SCHEMA public TO airflow_readonly;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO airflow_readonly;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO airflow_readonly;

-- Tabla de auditoría de accesos
CREATE TABLE IF NOT EXISTS auditoria_accesos (
    id SERIAL PRIMARY KEY,
    usuario TEXT NOT NULL,
    ip_origen INET,
    fecha_acceso TIMESTAMP DEFAULT NOW(),
    accion TEXT NOT NULL,
    tabla_afectada TEXT
);

-- Limitar número de conexiones simultáneas
ALTER ROLE airflow_readonly CONNECTION LIMIT 5;
