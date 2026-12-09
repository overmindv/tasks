-- +goose Up
ALTER TABLE task_activity_changes ADD COLUMN identity_confirmed boolean NOT NULL DEFAULT false;

-- Публикацию создаёт текущий обработчик Tasks. Связываем её только с записью
-- той же транзакции. Старые или добавленные вручную события историю не меняют.
-- +goose StatementBegin
CREATE FUNCTION confirm_task_publication() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, public AS $$
DECLARE
    payload jsonb;
    publication_revision bigint;
    event_time timestamptz;
BEGIN
    IF NOT pg_input_is_valid(NEW.message_key, 'uuid') THEN
        RETURN NEW;
    END IF;

    SELECT revision INTO publication_revision
    FROM task_activity_changes
    WHERE task_id = NEW.message_key::uuid
      AND xmin = pg_current_xact_id()::xid
      AND event_type = 'task.published' AND NOT identity_confirmed
    ORDER BY revision DESC
    LIMIT 1;

    IF NOT FOUND THEN
        RETURN NEW;
    END IF;

    payload := convert_from(NEW.message_value, 'UTF8')::jsonb;
    IF payload->>'event_type' IS DISTINCT FROM 'task.published'
        OR payload->>'task_id' IS DISTINCT FROM NEW.message_key
        OR payload->>'event_id' IS DISTINCT FROM NEW.id::text THEN
        RETURN NEW;
    END IF;

    event_time := (payload->>'occurred_at')::timestamptz;
    UPDATE task_activity_changes
    SET event_id = NEW.id, occurred_at = event_time, identity_confirmed = true
    WHERE revision = publication_revision;

    -- PostgreSQL хранит микросекунды. JSON на выходе содержит то же время.
    NEW.message_value := convert_to(jsonb_set(payload, '{occurred_at}', to_jsonb(event_time))::text, 'UTF8');
    RETURN NEW;
END;
$$;
-- +goose StatementEnd

CREATE TRIGGER confirm_task_publication
BEFORE INSERT ON outbox
FOR EACH ROW WHEN (NEW.topic = 'task.activity.v1')
EXECUTE FUNCTION confirm_task_publication();

-- Снятие с публикации может произойти при смене статуса, версии или удалении.
-- Используем ID и время из того же перехода.
-- +goose StatementBegin
CREATE FUNCTION enqueue_task_unpublication() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, public AS $$
BEGIN
    INSERT INTO outbox (id, topic, message_key, message_value)
    VALUES (NEW.event_id, 'task.activity.v1', NEW.task_id::text, convert_to(jsonb_build_object(
        'event_id', NEW.event_id,
        'event_type', NEW.event_type,
        'occurred_at', NEW.occurred_at,
        'task_id', NEW.task_id
    )::text, 'UTF8'));
    NEW.identity_confirmed := true;
    RETURN NEW;
END;
$$;
-- +goose StatementEnd

CREATE TRIGGER enqueue_task_unpublication
BEFORE INSERT ON task_activity_changes
FOR EACH ROW WHEN (NEW.event_type = 'task.unpublished')
EXECUTE FUNCTION enqueue_task_unpublication();

-- +goose Down
DROP TRIGGER enqueue_task_unpublication ON task_activity_changes;
DROP FUNCTION enqueue_task_unpublication();
DROP TRIGGER confirm_task_publication ON outbox;
DROP FUNCTION confirm_task_publication();
ALTER TABLE task_activity_changes DROP COLUMN identity_confirmed;
