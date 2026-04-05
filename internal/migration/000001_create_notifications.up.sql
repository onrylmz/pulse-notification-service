CREATE TYPE notification_priority AS ENUM ('high', 'normal', 'low');
CREATE TYPE notification_status AS ENUM ('pending', 'queued', 'sending', 'sent', 'failed', 'cancelled');
CREATE TYPE notification_channel AS ENUM ('email', 'sms', 'push');

CREATE TABLE notifications (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    batch_id            UUID,
    idempotency_key     TEXT UNIQUE,
    recipient           TEXT NOT NULL,
    channel             notification_channel NOT NULL,
    content             TEXT NOT NULL,
    subject             TEXT,
    priority            notification_priority NOT NULL DEFAULT 'normal',
    status              notification_status NOT NULL DEFAULT 'pending',
    attempts            INT NOT NULL DEFAULT 0,
    max_retries         INT NOT NULL DEFAULT 3,
    last_error          TEXT,
    provider_message_id TEXT,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_notifications_status ON notifications (status);
CREATE INDEX idx_notifications_channel ON notifications (channel);
CREATE INDEX idx_notifications_batch_id ON notifications (batch_id) WHERE batch_id IS NOT NULL;
CREATE INDEX idx_notifications_created_at ON notifications (created_at);
CREATE INDEX idx_notifications_status_channel_created ON notifications (status, channel, created_at);
