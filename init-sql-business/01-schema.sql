-- ============================================================
-- Esquema para datos - Base de Negocio
-- Normativa: LOEI, LOPD Ecuador, ISO 27001
-- ============================================================

-- Revocar permisos públicos
REVOKE ALL ON DATABASE etl_data FROM PUBLIC;
REVOKE ALL ON SCHEMA public FROM PUBLIC;

-- Crear esquemas con separación por sensibilidad
CREATE SCHEMA IF NOT EXISTS datos_publicos AUTHORIZATION etl_user;
CREATE SCHEMA IF NOT EXISTS datos_restringidos AUTHORIZATION etl_user;
CREATE SCHEMA IF NOT EXISTS auditoria AUTHORIZATION etl_user;

-- Rol de solo lectura para reportes
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'etl_readonly') THEN
        CREATE ROLE etl_readonly WITH LOGIN PASSWORD 'readonly_temp_change_me';
    END IF;
END
$$;

GRANT CONNECT ON DATABASE etl_data TO etl_readonly;
GRANT USAGE ON SCHEMA datos_publicos TO etl_readonly;
GRANT SELECT ON ALL TABLES IN SCHEMA datos_publicos TO etl_readonly;
ALTER DEFAULT PRIVILEGES IN SCHEMA datos_publicos GRANT SELECT ON TABLES TO etl_readonly;

-- ============================================================
-- Tabla principal con clasificación de sensibilidad
-- ============================================================
CREATE TABLE IF NOT EXISTS datos_publicos.datos_ciudadanos (
    id BIGSERIAL PRIMARY KEY,
    cedula TEXT NOT NULL,
    nombre TEXT NOT NULL,
    apellido TEXT NOT NULL,
    monto NUMERIC(15,2) NOT NULL CHECK (monto >= 0),
    fecha_registro TIMESTAMP NOT NULL,
    clasificacion_dato VARCHAR(10) NOT NULL CHECK (clasificacion_dato IN ('PUBLICA', 'MEDIA', 'ALTA')),
    dag_run_id TEXT NOT NULL,
    fecha_carga TIMESTAMP NOT NULL DEFAULT NOW(),
    fecha_actualizacion TIMESTAMP NOT NULL DEFAULT NOW(),
    UNIQUE (cedula, fecha_registro)
);

-- ============================================================
-- Tabla de watermarks para ETL incremental
-- ============================================================
CREATE TABLE IF NOT EXISTS auditoria.metadata_etl_watermarks (
    dag_id TEXT NOT NULL,
    tipo_fuente TEXT NOT NULL,
    ultima_ejecucion TIMESTAMP NOT NULL,
    registros_procesados BIGINT DEFAULT 0,
    PRIMARY KEY (dag_id, tipo_fuente)
);

-- ============================================================
-- Tabla de auditoría normativa
-- ============================================================
CREATE TABLE IF NOT EXISTS auditoria.auditoria_etl (
    id BIGSERIAL PRIMARY KEY,
    dag_id TEXT NOT NULL,
    execution_date TIMESTAMP NOT NULL,
    task_id TEXT NOT NULL,
    registros_procesados BIGINT NOT NULL DEFAULT 0,
    estado VARCHAR(20) NOT NULL CHECK (estado IN ('EXITOSO', 'FALLIDO', 'PARCIAL')),
    mensaje_error TEXT,
    usuario_responsable TEXT NOT NULL,
    ip_origen INET,
    metadata JSONB,
    fecha_registro TIMESTAMP DEFAULT NOW()
);

-- ============================================================
-- Tabla de auditoría de accesos
-- ============================================================
CREATE TABLE IF NOT EXISTS auditoria.auditoria_accesos (
    id SERIAL PRIMARY KEY,
    usuario TEXT NOT NULL,
    ip_origen INET,
    fecha_acceso TIMESTAMP DEFAULT NOW(),
    accion TEXT NOT NULL,
    tabla_afectada TEXT
);

-- ============================================================
-- Índices para performance
-- ============================================================
CREATE INDEX IF NOT EXISTS idx_datos_ciudadanos_cedula
    ON datos_publicos.datos_ciudadanos(cedula);

CREATE INDEX IF NOT EXISTS idx_datos_ciudadanos_fecha
    ON datos_publicos.datos_ciudadanos(fecha_registro);

CREATE INDEX IF NOT EXISTS idx_datos_ciudadanos_clasificacion
    ON datos_publicos.datos_ciudadanos(clasificacion_dato);

CREATE INDEX IF NOT EXISTS idx_auditoria_etl_fecha
    ON auditoria.auditoria_etl(fecha_registro);

CREATE INDEX IF NOT EXISTS idx_auditoria_etl_dag
    ON auditoria.auditoria_etl(dag_id, execution_date);

CREATE INDEX IF NOT EXISTS idx_auditoria_accesos_fecha
    ON auditoria.auditoria_accesos(fecha_acceso);

-- ============================================================
-- Función de trigger para actualizar fecha_actualizacion
-- ============================================================
CREATE OR REPLACE FUNCTION datos_publicos.update_fecha_actualizacion()
RETURNS TRIGGER AS $$
BEGIN
    NEW.fecha_actualizacion = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE TRIGGER trg_update_fecha_actualizacion
    BEFORE UPDATE ON datos_publicos.datos_ciudadanos
    FOR EACH ROW
    EXECUTE FUNCTION datos_publicos.update_fecha_actualizacion();
