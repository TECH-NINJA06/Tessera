-- GA readiness sign-offs (Phase 3 week 36; done when "GA checklist signed off"): who
-- signed which release, the full review they saw, and the manual or deferred items
-- they acknowledged. Operator data, not tenant data: owner only.
CREATE TABLE ga_signoffs (
    id           uuid PRIMARY KEY,
    signed_by    text NOT NULL CHECK (length(signed_by) BETWEEN 1 AND 200),
    signed_at    timestamptz NOT NULL DEFAULT now(),
    release      text NOT NULL,
    report       jsonb NOT NULL,
    acknowledged text[] NOT NULL DEFAULT '{}'
);
