-- LANKA-ID Analytics Database Initialization

-- Create schemas
CREATE SCHEMA IF NOT EXISTS config;
CREATE SCHEMA IF NOT EXISTS monitoring;
CREATE SCHEMA IF NOT EXISTS audit;

-- Service configuration table
CREATE TABLE config.services (
    id SERIAL PRIMARY KEY,
    service_name VARCHAR(100) NOT NULL UNIQUE,
    service_type VARCHAR(50) NOT NULL,
    department VARCHAR(100) NOT NULL,
    endpoint_url VARCHAR(255),
    is_active BOOLEAN DEFAULT true,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- District mapping table
CREATE TABLE config.districts (
    id SERIAL PRIMARY KEY,
    district_name VARCHAR(100) NOT NULL UNIQUE,
    province VARCHAR(100) NOT NULL,
    district_code VARCHAR(10) NOT NULL UNIQUE,
    population BIGINT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- System health monitoring
CREATE TABLE monitoring.system_health (
    id SERIAL PRIMARY KEY,
    component VARCHAR(100) NOT NULL,
    status VARCHAR(20) NOT NULL,
    response_time_ms INTEGER,
    error_message TEXT,
    checked_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Audit log for data access
CREATE TABLE audit.data_access_log (
    id SERIAL PRIMARY KEY,
    user_id VARCHAR(100),
    action VARCHAR(100) NOT NULL,
    resource VARCHAR(255) NOT NULL,
    ip_address INET,
    user_agent TEXT,
    accessed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Insert initial service data
INSERT INTO config.services (service_name, service_type, department) VALUES
('passport_renewal', 'document', 'Immigration'),
('nic_update', 'identity', 'Department of Registration'),
('driving_license', 'license', 'Department of Motor Traffic'),
('tax_filing', 'financial', 'Inland Revenue'),
('business_registration', 'registration', 'Registrar of Companies'),
('marriage_certificate', 'certificate', 'Department of Registration'),
('birth_certificate', 'certificate', 'Department of Registration'),
('police_clearance', 'clearance', 'Sri Lanka Police'),
('land_registration', 'property', 'Land Registry'),
('visa_application', 'immigration', 'Immigration');

-- Insert district data
INSERT INTO config.districts (district_name, province, district_code, population) VALUES
('Colombo', 'Western', 'CO', 2324349),
('Gampaha', 'Western', 'GA', 2304833),
('Kalutara', 'Western', 'KA', 1221948),
('Kandy', 'Central', 'KN', 1375382),
('Matale', 'Central', 'MT', 484531),
('Nuwara Eliya', 'Central', 'NE', 711644),
('Galle', 'Southern', 'GL', 1063334),
('Matara', 'Southern', 'MR', 814048),
('Hambantota', 'Southern', 'HB', 599903),
('Jaffna', 'Northern', 'JA', 583882),
('Kilinochchi', 'Northern', 'KI', 113510),
('Mannar', 'Northern', 'MN', 99570),
('Mullaitivu', 'Northern', 'MU', 92238),
('Vavuniya', 'Northern', 'VV', 172115),
('Anuradhapura', 'North Central', 'AP', 860575),
('Polonnaruwa', 'North Central', 'PX', 403335),
('Kurunegala', 'North Western', 'KG', 1618465),
('Puttalam', 'North Western', 'PT', 762396),
('Ratnapura', 'Sabaragamuwa', 'RP', 1088007),
('Kegalle', 'Sabaragamuwa', 'KE', 840648),
('Badulla', 'Uva', 'BD', 815405),
('Monaragala', 'Uva', 'MG', 451058),
('Batticaloa', 'Eastern', 'BC', 526567),
('Ampara', 'Eastern', 'AM', 649402),
('Trincomalee', 'Eastern', 'TC', 378182);

-- Create indexes for performance
CREATE INDEX idx_services_active ON config.services(is_active);
CREATE INDEX idx_health_component_time ON monitoring.system_health(component, checked_at);
CREATE INDEX idx_audit_accessed_at ON audit.data_access_log(accessed_at);
CREATE INDEX idx_districts_province ON config.districts(province);