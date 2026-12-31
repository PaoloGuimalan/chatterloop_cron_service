"""Read due Calendar reminders and enqueue them through the existing push worker."""
import argparse
from contextlib import closing
from datetime import UTC, datetime, timedelta
import json
import logging
from math import ceil
import os
from urllib.parse import quote_plus
from zoneinfo import ZoneInfo


QUEUE = "send_push"
REMINDER_LEAD = timedelta(hours=1)
logger = logging.getLogger(__name__)

CALENDAR_ENABLED = """EXISTS (SELECT 1 FROM core_variable WHERE key = 'features'
    AND value #> '{calendar,enable}' = 'true'::jsonb)"""
DUE_SERIES = """SELECT realm_id FROM event_series
    WHERE next_reminder_at <= %s AND canceled_at IS NULL
    ORDER BY next_reminder_at, realm_id LIMIT %s"""
LOCK_SERIES = f"""
    SELECT s.starts_at, s.time_zone, s.repeat_frequency, s.repeat_weekdays, s.next_reminder_slot,
        EXISTS (
            WITH RECURSIVE ancestry AS (
                SELECT event.id, event.parent_id, event.is_active, event.deletion_requested_at
                UNION
                SELECT p.id, p.parent_id, p.is_active, p.deletion_requested_at
                FROM community_realm p JOIN ancestry child ON p.id = child.parent_id
            )
            SELECT 1 FROM ancestry
            HAVING bool_or(parent_id IS NULL) AND bool_and(is_active AND deletion_requested_at IS NULL)
        ) AS active_scope,
        COALESCE(occurrence.title_override, s.title),
        COALESCE(occurrence.time_zone_override, s.time_zone),
        COALESCE(identity.name, NULLIF(TRIM(CONCAT_WS(' ', organizer.first_name, organizer.last_name)), ''), organizer.username),
        COALESCE(NULLIF(TRIM(CASE WHEN occurrence.override_venue THEN occurrence.venue_label_override
            ELSE s.venue_label END), ''), NULLIF(TRIM(bookmark.name), ''), venue.name),
        s.meeting_format
    FROM event_series s JOIN community_realm event ON event.id = s.realm_id AND event.type = 'event'
    LEFT JOIN event_occurrence_override occurrence ON occurrence.series_id = s.realm_id
        AND occurrence.original_local_date = s.next_reminder_slot
    LEFT JOIN map_place venue ON venue.id = CASE WHEN occurrence.override_venue THEN occurrence.place_override_id
        ELSE s.place_id END
    LEFT JOIN map_item bookmark ON bookmark.id = CASE WHEN occurrence.override_venue THEN occurrence.map_item_override_id
        ELSE s.map_item_id END
    LEFT JOIN community_realm identity ON identity.entity_id = s.host_entity_id
    LEFT JOIN user_account organizer ON organizer.entity_id = s.host_entity_id
    WHERE s.realm_id = %s AND s.next_reminder_at <= %s AND s.canceled_at IS NULL
        AND {CALENDAR_ENABLED}
    FOR UPDATE OF s SKIP LOCKED
"""
OVERRIDES = """SELECT original_local_date, starts_at_override, canceled_at
    FROM event_occurrence_override WHERE series_id = %s"""
RECIPIENTS = """
    SELECT attendee.entity_id FROM event_series s
    JOIN community_realm event ON event.id = s.realm_id
    LEFT JOIN community_realm host ON host.id = event.parent_id
    JOIN community_member attendee ON attendee.realm_id = event.id
    JOIN entity_role role ON role.id = attendee.role_id AND role.realm_id = attendee.realm_id
    JOIN entity_entity entity ON entity.id = attendee.entity_id
    WHERE s.realm_id = %s
        AND (
            (entity.type = 'user' AND EXISTS (
                SELECT 1 FROM user_account u WHERE u.entity_id = entity.id AND u.is_active
            )) OR (entity.type = 'realm' AND EXISTS (
                SELECT 1 FROM community_realm page WHERE page.entity_id = entity.id AND page.type = 'page'
                    AND page.parent_id IS NULL AND page.is_active AND page.deletion_requested_at IS NULL
            ))
        )
        AND NOT EXISTS (
            SELECT 1 FROM entity_block block
            WHERE (block.blocker_id = entity.id AND block.blocked_id IN (s.host_entity_id, event.created_by_id))
               OR (block.blocked_id = entity.id AND block.blocker_id IN (s.host_entity_id, event.created_by_id))
        )
        AND (
            (s.access = 'only_me' AND entity.id = event.created_by_id)
            OR (s.access <> 'only_me' AND (
                host.id IS NULL OR (host.type = 'page' AND (NOT host.is_private OR host.entity_id = entity.id))
                OR (host.type = 'page' AND EXISTS (
                    SELECT 1 FROM entity_follow f WHERE f.follower_id = entity.id AND f.followee_id = host.entity_id AND f.status
                )) OR EXISTS (
                    SELECT 1 FROM community_member member JOIN entity_role host_role
                        ON host_role.id = member.role_id AND host_role.realm_id = member.realm_id
                    WHERE member.realm_id = host.id AND member.entity_id = entity.id
                )
            ))
        )
    ORDER BY attendee.entity_id
"""
ADVANCE = """UPDATE event_series SET next_reminder_at = %s, next_reminder_slot = %s WHERE realm_id = %s"""


def reminder_payload(event_id, slot, starts_at, recipients, *, now, title, zone, host, venue, meeting_format):
    minutes = ceil((starts_at - now).total_seconds() / 60)
    lead = "1 hour" if minutes == 60 else f"{minutes} minute{'s' if minutes != 1 else ''}"
    local_zone = ZoneInfo(zone)
    local_start = starts_at.astimezone(local_zone)
    day = ("Today" if local_start.date() == now.astimezone(local_zone).date()
           else local_start.strftime("%a, %b ") + str(local_start.day))
    clock = local_start.strftime("%I:%M %p").lstrip("0")
    zone_label = zone.rsplit("/", 1)[-1].replace("_", " ")
    body = f"{day} at {clock} ({zone_label})"
    if host:
        body += f" · {' '.join(host.split())}"
    location = "Online event" if meeting_format == "online" else " ".join((venue or "").split())
    if location:
        body += f"\n{location}"
    return {
        "entity_ids": recipients,
        "channel": "chatterloop_activity_v2",
        "title": f"{' '.join(title.split())} starts in {lead}",
        "body": body,
        "tag": f"event-{event_id}-{slot}",
        "os_rendered": True,
        "all_devices": True,
        "expires_at_unix": int(starts_at.timestamp()),
        "data": {
            "type": "event_reminder", "route": f"/events/{event_id}?occurrence={slot}",
            "event_id": event_id, "occurrence_id": str(slot),
        },
    }


def slot_start(first, repeat, weekdays, overrides, slot):
    """Resolve a scheduled local date using the same wall-time rules as Calendar."""
    if slot in overrides:
        moved, canceled = overrides[slot]
        if canceled:
            return None
        if moved is not None:
            return moved
    elif slot != first.date() and not (
        slot > first.date() and (repeat == "daily" or (repeat == "weekly" and slot.weekday() in weekdays))
    ):
        return None
    if slot == first.date():
        return first.astimezone(UTC)
    return (first + (slot - first.date())).astimezone(UTC)


def next_slot(first, repeat, weekdays, overrides, now, after=None):
    def eligible(starts_at, slot):
        return starts_at is not None and starts_at > now and (after is None or (starts_at, slot) > after)

    candidates = []
    for slot in overrides:
        starts_at = slot_start(first, repeat, weekdays, overrides, slot)
        if eligible(starts_at, slot):
            candidates.append((starts_at, slot))
    first_day = first.date()
    if repeat == "none":
        starts_at = first.astimezone(UTC)
        if first_day not in overrides and eligible(starts_at, first_day):
            candidates.append((starts_at, first_day))
    else:
        reference = max(now, after[0]) if after else now
        day = max(first_day, reference.astimezone(first.tzinfo).date())
        # Each override can displace at most one ordinary weekly slot.
        for _ in range(8 * (len(overrides) + 2)):
            if day not in overrides:
                starts_at = slot_start(first, repeat, weekdays, overrides, day)
                if eligible(starts_at, day):
                    candidates.append((starts_at, day))
                    break
            day += timedelta(days=1)
    return min(candidates, default=(None, None))


def due_series(db, now, limit):
    with db, db.cursor() as cursor:
        cursor.execute(f"SELECT {CALENDAR_ENABLED}")
        if not cursor.fetchone()[0]:
            return None
        cursor.execute(DUE_SERIES, (now, limit))
        return [row[0] for row in cursor.fetchall()]


def dispatch(db, event_id, now, publish):
    # Serialize with Calendar edits and other cron runs. If the broker rejects
    # the publish, the transaction rolls back and the same cursor is retried.
    with db, db.cursor() as cursor:
        cursor.execute(LOCK_SERIES, (event_id, now))
        series = cursor.fetchone()
        if series is None:
            return False
        first_start, zone, repeat, weekdays, slot, active, title, display_zone, host, venue, meeting_format = series
        first = first_start.astimezone(ZoneInfo(zone))
        cursor.execute(OVERRIDES, (event_id,))
        overrides = {day: (moved, canceled is not None) for day, moved, canceled in cursor.fetchall()}
        starts_at = slot_start(first, repeat, weekdays, overrides, slot)
        after = None
        if starts_at is not None and starts_at > now and starts_at - REMINDER_LEAD <= now:
            if active:
                cursor.execute(RECIPIENTS, (event_id,))
                recipients = [row[0] for row in cursor.fetchall()]
                if recipients:
                    publish(reminder_payload(
                        event_id, slot, starts_at, recipients, now=now, title=title,
                        zone=display_zone, host=host, venue=venue, meeting_format=meeting_format,
                    ))
            after = (starts_at, slot)
        next_start, next_day = next_slot(first, repeat, weekdays, overrides, now, after)
        cursor.execute(ADVANCE, (next_start - REMINDER_LEAD if next_start else None, next_day, event_id))
        return True


def main():
    import pika
    import psycopg2
    from dotenv import load_dotenv

    load_dotenv()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true", help="enqueue due reminders and advance their schedules")
    parser.add_argument("--limit", type=int, default=500, metavar="COUNT")
    args = parser.parse_args()
    if not 1 <= args.limit <= 5000:
        parser.error("--limit must be between 1 and 5000")
    logging.basicConfig(level=logging.INFO)
    with closing(psycopg2.connect(
        host=os.getenv("DB_HOST"), dbname=os.getenv("DB_NAME"), user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASS"), port=int(os.getenv("DB_PORT", "5432")),
        sslmode="require", connect_timeout=30, application_name="event-reminders-cron",
    )) as db:
        if not args.apply:
            db.set_session(readonly=True)
        now = datetime.now(UTC)
        candidates = due_series(db, now, args.limit)
        if candidates is None:
            logger.info("Calendar is disabled.")
            return
        if not args.apply or not candidates:
            logger.info("%d event reminders due.", len(candidates))
            return
        params = pika.URLParameters("{}://{}:{}@{}:{}/{}?heartbeat=60".format(
            os.getenv("RABBITMQ_PROTOCOL", "amqp"), quote_plus(os.environ["RABBITMQ_USER"]),
            quote_plus(os.environ["RABBITMQ_PASS"]), os.environ["RABBITMQ_HOST"],
            os.environ["RABBITMQ_PORT"], quote_plus(os.getenv("RABBITMQ_VHOST") or "/"),
        ))
        params.blocked_connection_timeout = 30
        with closing(pika.BlockingConnection(params)) as broker:
            channel = broker.channel()
            channel.queue_declare(queue=QUEUE, durable=True)
            channel.confirm_delivery()

            def publish(payload):
                channel.basic_publish(exchange="", routing_key=QUEUE, mandatory=True, body=json.dumps(payload),
                    properties=pika.BasicProperties(delivery_mode=2, content_type="application/json"))

            count = sum(dispatch(db, event_id, now, publish) for event_id in candidates)
            logger.info("Advanced %d of %d due reminder schedules.", count, len(candidates))


if __name__ == "__main__":
    main()
