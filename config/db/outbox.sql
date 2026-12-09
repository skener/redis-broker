CREATE TABLE redis_outbox (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    route VARCHAR(255) NOT NULL,
    body LONGBLOB NOT NULL,
    status ENUM('pending', 'published') NOT NULL DEFAULT 'pending',
    created_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    published_at TIMESTAMP(3) NULL DEFAULT NULL,
    INDEX idx_status_id (status, id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;
