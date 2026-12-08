"""Exercise held and duplicate deliveries across restarts with deterministic faults."""
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from mock_sensor.replay import Replay


class ReplayCheckpoint(unittest.TestCase):
    def test_held_rows_survive_restart_and_fresh_replay_keeps_old_progress(self):
        source = Path(__file__).parent / "fixtures/champaign.txt"
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {
            "SOURCE_FILE": str(source), "START_DATE": "2006-12-17", "END_DATE": "2006-12-17T00:15Z",
            "GATEWAY_URL": "http://gateway:8000", "REPLAY_ID": "original",
            "LATE_RATE": "1", "DUPLICATE_RATE": "1"
        }):
            # The first source row is held the longest and is released last.
            with patch("mock_sensor.replay.random.randint", side_effect=[300, 30, 60]):
                replay = Replay(Path(tmp))
            replay.save()
            self.assertEqual(replay.status()["next_event_time"], "2006-12-17T00:05:00Z")
            with patch("mock_sensor.replay.urlopen") as send:
                send.return_value.__enter__.return_value.status = 202
                replay.send()
                resumed = Replay(Path(tmp))
                emitted = []
                while resumed.next_row():
                    body, code = resumed.send()
                    self.assertEqual(code, 200)
                    emitted.append(body["event_time"][11:16])
            self.assertEqual(emitted, ["00:05", "00:10", "00:10", "00:00", "00:00"])
            self.assertEqual(Replay(Path(tmp)).status()["state"], "complete")
            with patch.dict(os.environ, {"REPLAY_ID": "fresh", "DUPLICATE_RATE": "0", "LATE_RATE": "0"}):
                self.assertEqual(Replay(Path(tmp)).status()["next_event_time"], "2006-12-17T00:00:00Z")
            self.assertEqual(Replay(Path(tmp)).status()["state"], "complete")
