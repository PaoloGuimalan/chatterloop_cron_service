import importlib.util
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch


class FinderTests(unittest.TestCase):
    def test_lists_and_republishes_exact_markers_without_mutation(self):
        spec = importlib.util.spec_from_file_location('realm_cleanup_cron', Path(__file__).with_name('realm_cleanup_cron.py'))
        job = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(job)
        stamp = datetime(2026, 11, 22, tzinfo=timezone.utc)

        db = MagicMock()
        cursor = db.cursor.return_value.__enter__.return_value
        cursor.fetchall.return_value = [('r1', stamp)]

        sent = []
        listed = job.reconcile(db, apply=False, publish=sent.append)
        self.assertEqual(listed, 1)
        self.assertEqual(sent, [])
        self.assertEqual(job.reconcile(db, apply=True, publish=sent.append), 1)
        self.assertEqual(sent, [{'realm_id': 'r1', 'deletion_requested_at': stamp.isoformat()}])
        job.reconcile(db, apply=True, publish=sent.append)
        self.assertEqual(sent[0], sent[1])

        db.reset_mock()
        cursor.fetchall.side_effect = [[('r1', stamp)], [('r2', stamp)], []]
        sent.clear()

        def publish(payload):
            self.assertEqual(db.__exit__.call_count, len(sent) + 1)
            sent.append(payload)

        with patch.object(job, 'BATCH_SIZE', 1):
            self.assertEqual(job.reconcile(db, apply=True, publish=publish), 2)

        self.assertEqual([item['realm_id'] for item in sent], ['r1', 'r2'])
        statements = [call.args for call in cursor.execute.call_args_list]
        self.assertEqual(statements[::2], [('SET TRANSACTION READ ONLY',)] * 3)
        self.assertTrue(all(sql.startswith('SELECT') for sql, _ in statements[1::2]))
        self.assertEqual([params for _, params in statements[1::2]], [('', 1), ('r1', 1), ('r2', 1)])

    def test_failed_publish_is_not_success(self):
        spec = importlib.util.spec_from_file_location('realm_cleanup_cron', Path(__file__).with_name('realm_cleanup_cron.py'))
        job = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(job)
        db = MagicMock()
        cursor = db.cursor.return_value.__enter__.return_value
        cursor.fetchall.return_value = [('r', datetime.now(timezone.utc))]
        def unavailable(payload): raise OSError('broker unavailable')
        with self.assertRaises(OSError): job.reconcile(db, apply=True, publish=unavailable)
        db.__exit__.assert_called_once_with(None, None, None)


if __name__ == '__main__': unittest.main()
