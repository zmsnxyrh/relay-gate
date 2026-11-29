-- ===================================================================
-- v2.5 长连接接入模式：bot_config 增列
--   connection_mode / ws_bot_id / ws_secret_cipher
-- 凭证同构：ws_secret_cipher 为 AES-GCM 密文（enc:v1: 前缀，主密钥 env 注入）
-- ===================================================================

ALTER TABLE bot_config
    ADD COLUMN connection_mode  VARCHAR(16)   NOT NULL DEFAULT 'webhook',
    ADD COLUMN ws_bot_id        VARCHAR(64),
    ADD COLUMN ws_secret_cipher VARCHAR(1024);

COMMENT ON COLUMN bot_config.connection_mode IS '接入模式码值：webhook=URL 回调（默认） / longconn=长连接（仅智能机器人适用，ConnectionMode.code）';
COMMENT ON COLUMN bot_config.ws_bot_id IS '长连接 BotID（官方后台 API 模式-长连接获取；longconn 模式必填）';
COMMENT ON COLUMN bot_config.ws_secret_cipher IS '长连接专用 Secret 密文（enc:v1: 前缀 AES-GCM；与回调模式 token/aes_key 不同套）';
