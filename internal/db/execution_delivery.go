package db

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/eventlog"
)

type TerminalDelivery struct {
	Event    eventlog.Event
	Publish  bool
	Callback []byte
}

func ClaimTerminalDelivery(ctx context.Context, pool *pgxpool.Pool) (*TerminalDelivery, error) {
	var delivery TerminalDelivery
	var event []byte
	err := pool.QueryRow(ctx, `
		WITH due AS (
			SELECT submission_id FROM execution_terminal_deliveries
			WHERE next_attempt_at <= now() AND (published_at IS NULL OR callback IS NOT NULL)
			ORDER BY next_attempt_at LIMIT 1 FOR UPDATE SKIP LOCKED
		)
		UPDATE execution_terminal_deliveries d SET next_attempt_at = now() + interval '1 minute'
		FROM due WHERE d.submission_id = due.submission_id
		RETURNING d.event, d.published_at IS NULL, d.callback`,
	).Scan(&event, &delivery.Publish, &delivery.Callback)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &delivery, json.Unmarshal(event, &delivery.Event)
}

func updateTerminalEvent(ctx context.Context, writer verdictWriter, id uuid.UUID, event eventlog.Event) error {
	data, err := json.Marshal(event)
	if err != nil {
		return err
	}
	_, err = writer.Exec(ctx, `
		UPDATE execution_terminal_deliveries SET event = $2
		WHERE submission_id = $1 AND published_at IS NULL`, id, data)
	return err
}

func MarkTerminalPublished(ctx context.Context, pool *pgxpool.Pool, id uuid.UUID) error {
	_, err := pool.Exec(ctx, `
		UPDATE execution_terminal_deliveries SET published_at = now() WHERE submission_id = $1`, id)
	return err
}

func RecordCallbackAttempt(ctx context.Context, pool *pgxpool.Pool, id uuid.UUID, delivered bool) error {
	_, err := pool.Exec(ctx, `
		WITH attempt AS (
			UPDATE execution_terminal_deliveries
			SET callback_attempts = callback_attempts + 1,
				callback = CASE WHEN $2 OR callback_attempts + 1 >= 8 THEN NULL ELSE callback END
			WHERE submission_id = $1 AND callback IS NOT NULL RETURNING submission_id
		)
		UPDATE submissions SET webhook_delivered_at = now()
		WHERE $2 AND id IN (SELECT submission_id FROM attempt)`, id, delivered)
	return err
}
