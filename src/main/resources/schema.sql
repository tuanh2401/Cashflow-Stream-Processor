IF OBJECT_ID(N'dbo.LIMIT_CONFIG', N'U') IS NULL
CREATE TABLE dbo.LIMIT_CONFIG (
    id               BIGINT IDENTITY(1,1) PRIMARY KEY,
    rule_code        VARCHAR(50)    NOT NULL UNIQUE,
    threshold_amount DECIMAL(19, 2) NOT NULL,
    window_seconds   INT            NULL,
    ratio_percent    INT            NULL,
    enabled          BIT            NOT NULL DEFAULT 1,
    description      NVARCHAR(255)  NULL,
    updated_at       DATETIME2      NOT NULL DEFAULT SYSUTCDATETIME()
);

IF OBJECT_ID(N'dbo.ALERT_EVENT', N'U') IS NULL
CREATE TABLE dbo.ALERT_EVENT (
    id               BIGINT IDENTITY(1,1) PRIMARY KEY,
    batch_name       VARCHAR(100)   NOT NULL,
    transaction_id   VARCHAR(64)    NOT NULL,
    account_id       VARCHAR(64)    NOT NULL,
    rule_code        VARCHAR(50)    NOT NULL,
    violated_amount  DECIMAL(19, 2) NOT NULL,
    threshold_amount DECIMAL(19, 2) NOT NULL,
    description      NVARCHAR(500)  NULL,
    status           VARCHAR(30)    NOT NULL DEFAULT 'OPEN',
    event_timestamp  DATETIME2      NOT NULL,
    created_at       DATETIME2      NOT NULL DEFAULT SYSUTCDATETIME()
);

IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE name = N'IX_ALERT_EVENT_BATCH' AND object_id = OBJECT_ID(N'dbo.ALERT_EVENT')
)
CREATE INDEX IX_ALERT_EVENT_BATCH ON dbo.ALERT_EVENT (batch_name);

IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE name = N'IX_ALERT_EVENT_ACCOUNT' AND object_id = OBJECT_ID(N'dbo.ALERT_EVENT')
)
CREATE INDEX IX_ALERT_EVENT_ACCOUNT ON dbo.ALERT_EVENT (account_id, rule_code);

IF OBJECT_ID(N'dbo.AUDIT_LOG', N'U') IS NULL
CREATE TABLE dbo.AUDIT_LOG (
    id                BIGINT IDENTITY(1,1) PRIMARY KEY,
    batch_name        VARCHAR(100)   NOT NULL,
    total_processed   BIGINT         NOT NULL,
    total_alerts      BIGINT         NOT NULL,
    execution_time_ms BIGINT         NOT NULL,
    tps               DECIMAL(12, 2) NOT NULL,
    status            VARCHAR(30)    NOT NULL,
    created_at        DATETIME2      NOT NULL DEFAULT SYSUTCDATETIME()
);
