-- ===================================================================
-- relay-gate 初始 schema
-- 约束：禁外键，软引用列 xxx_id/key + 索引 + 注释，
--       完整性/级联由服务层处理
-- ===================================================================

-- ------------------------------------------------------------------
-- bot 配置表：运行时真身；种子 yaml 兜底，30s 刷新热生效
-- 凭证字段（*_cipher）为 AES-GCM 密文，主密钥存 K8s Secret/env
-- ------------------------------------------------------------------
CREATE TABLE bot_config (
    id                       BIGSERIAL PRIMARY KEY,
    bot_key                  VARCHAR(64)  NOT NULL,
    type                     VARCHAR(16)  NOT NULL,
    corp_id                  VARCHAR(64),
    agent_id                 VARCHAR(32),
    secret_cipher            VARCHAR(1024),
    token_cipher             VARCHAR(1024),
    aes_key_cipher           VARCHAR(1024),
    agent_base_url       VARCHAR(256) NOT NULL,
    agent_api_key_cipher VARCHAR(1024),
    allowed_msg_types        VARCHAR(512) NOT NULL DEFAULT 'text',
    streaming                BOOLEAN      NOT NULL DEFAULT FALSE,
    webhook_url              VARCHAR(512),
    chat_targets             JSONB        NOT NULL DEFAULT '{}'::jsonb,
    prompts                  JSONB        NOT NULL DEFAULT '{}'::jsonb,
    enabled                  BOOLEAN      NOT NULL DEFAULT TRUE,
    created_at               TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at               TIMESTAMPTZ  NOT NULL DEFAULT now(),
    CONSTRAINT uk_bot_config_bot_key UNIQUE (bot_key)
);

COMMENT ON TABLE bot_config IS 'bot 配置真身（yaml 种子/兜底同构）';
COMMENT ON COLUMN bot_config.bot_key IS '机器人唯一标识，路由命名空间（去重键/限流键均含它）';
COMMENT ON COLUMN bot_config.type IS '协议类型码值：smart=智能机器人 / app=自建应用（BotType.code）';
COMMENT ON COLUMN bot_config.corp_id IS '企业 CorpID（自建应用 receiveid 校验用；智能机器人可空）';
COMMENT ON COLUMN bot_config.agent_id IS '自建应用 agentId（智能机器人可空）';
COMMENT ON COLUMN bot_config.secret_cipher IS '自建应用 secret 密文（enc:v1: 前缀 AES-GCM，主密钥 env 注入）';
COMMENT ON COLUMN bot_config.token_cipher IS '回调验签 token 密文（enc:v1: 前缀）';
COMMENT ON COLUMN bot_config.aes_key_cipher IS '回调加解密 EncodingAESKey 密文（enc:v1: 前缀）';
COMMENT ON COLUMN bot_config.agent_base_url IS 'agent 内网地址（per-bot 路由，内网直连）';
COMMENT ON COLUMN bot_config.agent_api_key_cipher IS '调用 agent 的 API key 密文（enc:v1: 前缀）';
COMMENT ON COLUMN bot_config.allowed_msg_types IS '消息类型白名单，逗号分隔（多媒体 v1 不放行）';
COMMENT ON COLUMN bot_config.streaming IS '是否启用流式回复（仅智能机器人有效）';
COMMENT ON COLUMN bot_config.webhook_url IS '推送用 webhook 地址（仅内部群；可空）';
COMMENT ON COLUMN bot_config.chat_targets IS 'chatId→webhookUrl 映射（push webhook 通道寻址）';
COMMENT ON COLUMN bot_config.prompts IS 'per-bot 提示文案覆盖（key 见 PromptKey：too_large/busy/fail）';
COMMENT ON COLUMN bot_config.enabled IS '是否启用（false 则该 bot 回调拒绝）';
COMMENT ON COLUMN bot_config.created_at IS '创建时间';
COMMENT ON COLUMN bot_config.updated_at IS '最后更新时间';

CREATE INDEX idx_bot_config_enabled ON bot_config (enabled);

-- ------------------------------------------------------------------
-- 死信表：stream 死信缓冲搬运归档（搬运成功才删）；payload JSONB 存 UnifiedMessage 全文
-- ------------------------------------------------------------------
CREATE TABLE dead_letter (
    id          BIGSERIAL PRIMARY KEY,
    bot_key     VARCHAR(64)  NOT NULL,
    msg_id      VARCHAR(128) NOT NULL,
    message_id  VARCHAR(64)  NOT NULL,
    payload     JSONB        NOT NULL,
    fail_reason VARCHAR(1024),
    retry_count INT          NOT NULL DEFAULT 0,
    status      VARCHAR(16)  NOT NULL DEFAULT 'pending',
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT now(),
    replayed_at TIMESTAMPTZ,
    CONSTRAINT uk_dead_letter_msg_id UNIQUE (msg_id),
    CONSTRAINT ck_dead_letter_status CHECK (status IN ('pending', 'replayed'))
);

COMMENT ON TABLE dead_letter IS '死信全量归档（重试耗尽的消息）';
COMMENT ON COLUMN dead_letter.bot_key IS '所属 bot（软引用 bot_config.bot_key，无外键约束）';
COMMENT ON COLUMN dead_letter.msg_id IS '企微原始 msgid（唯一约束：搬运幂等，INSERT ON CONFLICT DO NOTHING）';
COMMENT ON COLUMN dead_letter.message_id IS 'relay 投递ID（UUID，send/append 寻址凭据）';
COMMENT ON COLUMN dead_letter.payload IS 'UnifiedMessage 全文 JSON（含 raw）';
COMMENT ON COLUMN dead_letter.fail_reason IS '最后失败原因';
COMMENT ON COLUMN dead_letter.retry_count IS '已重试次数';
COMMENT ON COLUMN dead_letter.status IS '状态码值：pending=待处理 / replayed=已重放（DeadLetterStatus.code）';
COMMENT ON COLUMN dead_letter.created_at IS '进入死信时间';
COMMENT ON COLUMN dead_letter.replayed_at IS '重放时间';

-- 排序列白名单仅 created_at/id/status，见 DeadLetterMapper.xml（禁任意列拼接）
CREATE INDEX idx_dead_letter_status_created ON dead_letter (status, created_at);
CREATE INDEX idx_dead_letter_bot_key ON dead_letter (bot_key);
