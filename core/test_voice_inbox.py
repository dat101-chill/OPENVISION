import unittest
from unittest.mock import call, patch

from voice_inbox import VoiceInbox, is_submission_command


def entry(goal="submit", outbox_id=2, state="active"):
    return {"outbox_id": outbox_id, "incident_id": 7, "goal_id": goal,
            "artifact": "installer", "published_kind": "alert", "live_state": state}


def fact(entity, revision, payload):
    return {"source_id": "lab", "event_id": f"{entity}-{revision}", "project_id": "P1",
            "entity_id": entity, "revision": revision, "payload": payload, "observed_at": "now"}


class VoiceInboxTests(unittest.TestCase):
    def setUp(self):
        self.inbox = VoiceInbox(8788, "token-for-test-data-only", "P1", "submit")
        self.goal = fact("submit", 1, {"required_artifact": "installer", "note": "private fixture"})
        self.build = fact("installer", 43, {"status": "failed"})
        self.card = {"id": 7, "project_id": "P1", "goal_id": "submit", "state": "active",
                     "artifact": "installer", "evidence": {"goal": self.goal, "builds": [self.build]}}
        self.context = {"goal": self.goal, "candidate_builds": [self.build], "as_of": "now"}

    def test_only_complete_allowlisted_commands(self):
        self.assertTrue(is_submission_command("MỞ THẺ ĐANG CHẶN BÀ NỘP!"))
        self.assertTrue(is_submission_command("Xem thẻ bản nộp."))
        self.assertTrue(is_submission_command("XEM THẺ BÀ NỘP"))
        self.assertFalse(is_submission_command("Đừng mở thẻ đang chặn bản nộp"))
        self.assertFalse(is_submission_command("Mở thẻ đang chặn bản khác"))

    def test_open_matches_configured_goal_and_returns_only_build_metadata(self):
        with patch.object(self.inbox, "get", side_effect=[
            {"entries": [entry("other", 1), entry()]}, self.card, self.context,
        ]) as get:
            result = self.inbox.open_submission()
        self.assertEqual(get.call_args_list, [call("/inbox?after=0&limit=100"),
                                               call("/outbox/2/card"), call("/goals/submit/context")])
        self.assertEqual(result, {"status": "opened", "card": {
            "artifact": "installer", "revision": 43, "source": "lab", "event": "installer-43",
            "observed_at": "now", "as_of": "now",
        }})

    def test_resolved_or_unrelated_alerts_are_not_selected(self):
        with patch.object(self.inbox, "get", return_value={"entries": [entry("other", 1), entry(state="resolved")]}):
            self.assertEqual(self.inbox.open_submission(), {"status": "empty"})

    def test_newer_build_pass_closes_view_before_worker_reconciles(self):
        updated = {**self.context, "candidate_builds": [fact("installer", 44, {"status": "passed"})]}
        with patch.object(self.inbox, "get", side_effect=[{"entries": [entry()]}, self.card, updated]):
            self.assertEqual(self.inbox.open_submission(), {"status": "stale"})

    def test_late_reconciled_card_keeps_current_build_proof(self):
        card = {**self.card, "evidence": {"goal": self.goal, "current_build": self.build}}
        with patch.object(self.inbox, "get", side_effect=[{"entries": [entry()]}, card, self.context]):
            self.assertEqual(self.inbox.open_submission()["status"], "opened")

    def test_cursor_does_not_hide_conflicting_alert(self):
        page = {"entries": [entry("other", i) for i in range(1, 100)] + [entry(outbox_id=100)]}
        with patch.object(self.inbox, "get", side_effect=[page, {"entries": [entry(outbox_id=101)]}]) as get:
            self.assertEqual(self.inbox.open_submission(), {"status": "ambiguous"})
        self.assertEqual(get.call_args_list[-1], call("/inbox?after=100&limit=100"))

    def test_absent_or_invalid_response_is_not_treated_as_empty(self):
        for response in (None, {"entries": None}, {"entries": [entry(outbox_id=0)]}):
            with self.subTest(response=response), patch.object(self.inbox, "get", return_value=response):
                self.assertEqual(self.inbox.open_submission(), {"status": "unavailable"})
