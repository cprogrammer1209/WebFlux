-- PostgreSQL schema initialization for reactive demo
-- This file will be automatically executed by Spring Boot when using R2DBC

CREATE TABLE IF NOT EXISTS users (
    id BIGSERIAL PRIMARY KEY,
    username VARCHAR(50) NOT NULL UNIQUE,
    email VARCHAR(100) NOT NULL UNIQUE,
    first_name VARCHAR(50) NOT NULL,
    last_name VARCHAR(50) NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'ACTIVE',
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- Create indexes for better query performance
CREATE INDEX IF NOT EXISTS idx_users_username ON users(username);
CREATE INDEX IF NOT EXISTS idx_users_email ON users(email);
CREATE INDEX IF NOT EXISTS idx_users_status ON users(status);
CREATE INDEX IF NOT EXISTS idx_users_created_at ON users(created_at);

-- Insert some sample data for testing
INSERT INTO users (username, email, first_name, last_name, status, created_at, updated_at)
VALUES
    ('johndoe', 'john.doe@example.com', 'John', 'Doe', 'ACTIVE', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP),
    ('janesmith', 'jane.smith@example.com', 'Jane', 'Smith', 'ACTIVE', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP),
    ('bobwilson', 'bob.wilson@example.com', 'Bob', 'Wilson', 'INACTIVE', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP),
    ('alicebrown', 'alice.brown@example.com', 'Alice', 'Brown', 'ACTIVE', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
ON CONFLICT (username) DO NOTHING;

-- Create a sequence for ID generation (optional, R2DBC handles this automatically)
-- CREATE SEQUENCE IF NOT EXISTS user_id_seq START WITH 1 INCREMENT BY 1;

-- Comments explaining the reactive database setup
/*
This schema demonstrates:

1. Basic table creation for reactive R2DBC operations
2. Proper indexing for query performance in reactive streams
3. Sample data for testing reactive endpoints
4. PostgreSQL-specific features that work well with R2DBC

Key considerations for reactive databases:
- Use appropriate indexes to avoid blocking operations
- Consider partitioning for large tables
- Use connection pooling (configured in application.properties)
- Design for eventual consistency if using multiple databases
*/
