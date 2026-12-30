from datetime import UTC, date, datetime, timedelta
import unittest
from unittest.mock import MagicMock, Mock
from zoneinfo import ZoneInfo

from event_reminders_cron import ADVANCE, DUE_SERIES, RECIPIENTS, dispatch, due_series, next_slot, reminder_payload, slot_start


class ReminderCronTests(unittest.TestCase):
    def setUp(self):
        self.db = MagicMock()
        self.cursor = self.db.cursor.return_value.__enter__.return_value
        self.publish = Mock()
        self.start = datetime(2026, 11, 3, 8, tzinfo=UTC)
        self.now = self.start - timedelta(minutes=40)

    def queue_due_daily_event(self):
        self.cursor.fetchone.return_value = (
            self.start, "UTC", "daily", [], self.start.date(), True,
            "Coffee ride", "Asia/Manila", "Weekend Riders", "Escolta Coffee House", "in_person",
        )
        self.cursor.fetchall.side_effect = [[], [("attendee",)]]

    def test_disabled_calendar_does_not_read_the_event_table(self):
        self.cursor.fetchone.return_value = (False,)
        self.assertIsNone(due_series(self.db, self.now, 500))
        self.cursor.execute.assert_called_once()
        self.assertIn("core_variable", self.cursor.execute.call_args.args[0])

    def test_due_scan_is_bounded(self):
        self.cursor.fetchone.return_value = (True,)
        self.cursor.fetchall.return_value = [("event-a",), ("event-b",)]
        self.assertEqual(due_series(self.db, self.now, 50), ["event-a", "event-b"])
        self.cursor.execute.assert_called_with(DUE_SERIES, (self.now, 50))

    def test_publish_uses_the_occurrence_expiry_and_then_advances_the_cursor(self):
        self.queue_due_daily_event()

        def broker(payload):
            self.cursor.execute.assert_called_with(RECIPIENTS, ("event",))
            self.assertEqual(payload["entity_ids"], ["attendee"])
            self.assertEqual(payload["expires_at_unix"], int(self.start.timestamp()))
            self.assertEqual(payload["data"]["occurrence_id"], "2026-11-03")
            self.assertEqual(payload["title"], "Coffee ride starts in 40 minutes")
            self.assertEqual(payload["body"], "Today at 4:00 PM (Manila) · Weekend Riders\nEscolta Coffee House")
            self.assertEqual(payload["data"]["route"], "/events/event?occurrence=2026-11-03")

        self.assertTrue(dispatch(self.db, "event", self.now, broker))
        self.cursor.execute.assert_called_with(ADVANCE, (
            self.start + timedelta(hours=23), date(2026, 11, 4), "event",
        ))

    def test_broker_error_leaves_the_cursor_due_for_retry(self):
        self.queue_due_daily_event()
        self.publish.side_effect = RuntimeError("broker refused message")
        with self.assertRaisesRegex(RuntimeError, "broker refused"):
            dispatch(self.db, "event", self.now, self.publish)
        self.cursor.execute.assert_called_with(RECIPIENTS, ("event",))
        self.assertEqual(self.db.__exit__.call_args.args[0], RuntimeError)

    def test_canceled_slot_is_skipped_and_inactive_host_keeps_future_repeats(self):
        self.cursor.fetchone.return_value = (
            self.start, "UTC", "daily", [], self.start.date(), False, "Coffee ride", "UTC", None, None, None,
        )
        self.cursor.fetchall.return_value = [(self.start.date(), None, self.now)]
        self.assertTrue(dispatch(self.db, "event", self.now, self.publish))
        self.publish.assert_not_called()
        self.cursor.execute.assert_called_with(ADVANCE, (
            self.start + timedelta(hours=23), date(2026, 11, 4), "event",
        ))

    def test_expired_lone_occurrence_is_cleared_without_sending(self):
        self.cursor.fetchone.return_value = (
            self.start, "UTC", "none", [], self.start.date(), True, "Coffee ride", "UTC", None, None, None,
        )
        self.cursor.fetchall.return_value = []
        self.assertTrue(dispatch(self.db, "event", self.start, self.publish))
        self.publish.assert_not_called()
        self.cursor.execute.assert_called_with(ADVANCE, (None, None, "event"))

    def test_repeating_local_time_survives_the_daylight_saving_change(self):
        zone = ZoneInfo("America/New_York")
        first = datetime(2026, 10, 25, 1, 30, tzinfo=zone)
        slot = date(2026, 11, 1)
        self.assertEqual(slot_start(first, "weekly", [6], {}, slot), datetime(2026, 11, 1, 5, 30, tzinfo=UTC))
        self.assertEqual(slot_start(first, "weekly", [6], {}, date(2026, 11, 8)),
                         datetime(2026, 11, 8, 6, 30, tzinfo=UTC))

    def test_reminder_is_skipped_if_no_attendees_can_receive_it(self):
        self.queue_due_daily_event()
        self.cursor.fetchall.side_effect = [[], []]
        self.assertTrue(dispatch(self.db, "event", self.now, self.publish))
        self.publish.assert_not_called()
        self.cursor.execute.assert_called_with(ADVANCE, (
            self.start + timedelta(hours=23), date(2026, 11, 4), "event",
        ))

    def test_online_reminder_uses_the_meeting_format_on_the_third_line(self):
        payload = reminder_payload(
            "event", self.start.date(), self.start, ["attendee"], now=self.now,
            title="Route briefing", zone="Asia/Manila", host="Weekend Riders",
            venue=None, meeting_format="online",
        )
        self.assertEqual(payload["title"], "Route briefing starts in 40 minutes")
        self.assertEqual(payload["body"], "Today at 4:00 PM (Manila) · Weekend Riders\nOnline event")

    def test_after_midnight_uses_the_occurrence_date_and_one_hour_wording(self):
        start = datetime(2026, 11, 3, 16, 15, tzinfo=UTC)
        payload = reminder_payload(
            "event", date(2026, 11, 4), start, ["attendee"], now=start - timedelta(hours=1),
            title="Coffee ride", zone="Asia/Manila", host=None, venue=None, meeting_format=None,
        )
        self.assertEqual(payload["title"], "Coffee ride starts in 1 hour")
        self.assertEqual(payload["body"], "Wed, Nov 4 at 12:15 AM (Manila)")
        self.assertEqual(payload["data"]["route"], "/events/event?occurrence=2026-11-04")

    def test_moved_occurrence_keeps_its_original_date_and_participates_in_time_order(self):
        first = datetime(2026, 2, 1, 9, tzinfo=UTC)
        slot = date(2026, 2, 7)
        moved = datetime(2026, 2, 2, 8, 30, tzinfo=UTC)
        self.assertEqual(next_slot(first, "daily", [], {slot: (moved, False)}, first), (moved, slot))
        self.assertEqual(next_slot(first, "daily", [], {slot: (moved, False)}, first, (moved, slot)),
                         (datetime(2026, 2, 2, 9, tzinfo=UTC), date(2026, 2, 2)))
