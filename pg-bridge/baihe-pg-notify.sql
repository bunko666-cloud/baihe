-- 台灣百合 Baihe v0.1.0 — PostgreSQL 19 LISTEN/NOTIFY 推播佇列橋接腳本
-- 寫入 baihe_outbox 即透過 pg_notify('baihe_outbox', ...) 觸發本機 baihe-server /api/push

CREATE TABLE IF NOT EXISTS baihe_outbox (
    id          bigserial PRIMARY KEY,
    target      text NOT NULL,
    topic       text NOT NULL DEFAULT 'monitor.pg',
    level       text NOT NULL DEFAULT 'warn',
    title       text NOT NULL,
    body        text NOT NULL,
    actions     jsonb NOT NULL DEFAULT '["確認收到"]'::jsonb,
    created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE OR REPLACE FUNCTION fn_baihe_notify() RETURNS trigger AS '
BEGIN
    PERFORM pg_notify(
        ''baihe_outbox'',
        json_build_object(
            ''pg_id'', NEW.id,
            ''target'', NEW.target,
            ''topic'', NEW.topic,
            ''level'', NEW.level,
            ''title'', NEW.title,
            ''body'', NEW.body,
            ''actions'', NEW.actions
        )::text
    );
    RETURN NEW;
END;
' LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_baihe_outbox ON baihe_outbox;
CREATE TRIGGER trg_baihe_outbox
AFTER INSERT ON baihe_outbox
FOR EACH ROW EXECUTE FUNCTION fn_baihe_notify();

-- 範例：觸發一則嚴重告警並附帶手機一鍵回覆按鈕
-- INSERT INTO baihe_outbox (target, topic, level, title, body, actions)
-- VALUES (
--     'Android-A56',
--     'monitor.pg',
--     'critical',
--     'PG 19 主庫連線數水位偏高 (92%)',
--     '活躍連線達 92%，請確認是否清理閒置連線。',
--     '["確認收到", "批准", "駁回"]'::jsonb
-- );
