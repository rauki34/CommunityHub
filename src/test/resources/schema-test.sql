DROP TABLE IF EXISTS tb_voucher_order;
CREATE TABLE tb_voucher_order (
    id BIGINT NOT NULL PRIMARY KEY,
    user_id BIGINT NOT NULL,
    voucher_id BIGINT NOT NULL,
    pay_type TINYINT DEFAULT 1 NOT NULL,
    status TINYINT DEFAULT 1 NOT NULL,
    create_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL,
    expire_time TIMESTAMP NULL,
    active_flag TINYINT NULL DEFAULT 1,
    pay_time TIMESTAMP NULL,
    use_time TIMESTAMP NULL,
    refund_time TIMESTAMP NULL,
    update_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL,
    CONSTRAINT uk_active_user_voucher UNIQUE (user_id, voucher_id, active_flag)
);
CREATE INDEX idx_status_expire ON tb_voucher_order (status, expire_time);

DROP TABLE IF EXISTS tb_seckill_voucher;
CREATE TABLE tb_seckill_voucher (
    voucher_id BIGINT NOT NULL PRIMARY KEY,
    stock INT DEFAULT 0 NOT NULL,
    create_time TIMESTAMP NULL,
    begin_time TIMESTAMP NULL,
    end_time TIMESTAMP NULL,
    update_time TIMESTAMP NULL
);

DROP TABLE IF EXISTS tb_voucher;
CREATE TABLE tb_voucher (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    shop_id BIGINT NULL,
    title VARCHAR(255) NULL,
    sub_title VARCHAR(255) NULL,
    rules VARCHAR(1024) NULL,
    pay_value BIGINT DEFAULT 0 NOT NULL,
    actual_value BIGINT DEFAULT 0 NOT NULL,
    type TINYINT DEFAULT 0 NOT NULL,
    status TINYINT DEFAULT 1 NOT NULL,
    create_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    update_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

DROP TABLE IF EXISTS tb_shop;
CREATE TABLE tb_shop (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    name VARCHAR(128) DEFAULT '' NOT NULL,
    type_id BIGINT DEFAULT 1 NOT NULL,
    images VARCHAR(1024) DEFAULT '' NOT NULL,
    area VARCHAR(128) NULL,
    address VARCHAR(255) DEFAULT '' NOT NULL,
    x DOUBLE DEFAULT 0 NOT NULL,
    y DOUBLE DEFAULT 0 NOT NULL,
    avg_price BIGINT NULL,
    sold INT DEFAULT 0 NOT NULL,
    comments INT DEFAULT 0 NOT NULL,
    score INT DEFAULT 0 NOT NULL,
    open_hours VARCHAR(32) NULL,
    create_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    update_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

DROP TABLE IF EXISTS tb_shop_hot_event;
CREATE TABLE tb_shop_hot_event (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    event_id VARCHAR(64) NOT NULL,
    shop_id BIGINT NOT NULL,
    user_id BIGINT NULL,
    event_type VARCHAR(16) NOT NULL,
    event_time BIGINT NOT NULL,
    create_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uk_event_id UNIQUE (event_id)
);
CREATE INDEX idx_hot_event_time ON tb_shop_hot_event (event_time);

