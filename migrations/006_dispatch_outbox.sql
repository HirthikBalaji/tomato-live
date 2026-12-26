CREATE TABLE IF NOT EXISTS dispatch_outbox (
  id BIGSERIAL PRIMARY KEY,
  order_id UUID NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
  event_type TEXT NOT NULL DEFAULT 'dispatch_ready',
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  dispatched_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_dispatch_outbox_pending
  ON dispatch_outbox(created_at) WHERE dispatched_at IS NULL;
