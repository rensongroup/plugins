from unittest import TestCase
from unittest.mock import MagicMock, patch


class VentilationDummyTest(TestCase):
    def _make_dummy(self):
        from ..ventilation import VentilationDummy

        ventilation_dto = MagicMock(min_level=1, max_level=3)
        return VentilationDummy(ventilation_dto, report_status=MagicMock())

    def test_starts_in_automatic_mode(self):
        dummy = self._make_dummy()

        self.assertEqual(dummy.mode, "automatic")

        with patch("random.randint", return_value=2):
            dummy.update()

        self.assertEqual(dummy.mode, "automatic")

    def test_set_auto_sets_automatic_mode(self):
        dummy = self._make_dummy()
        dummy.set_manual(level=2, timer=60)

        dummy.set_auto()

        self.assertEqual(dummy.mode, "automatic")

    def test_expired_manual_mode_returns_to_automatic(self):
        dummy = self._make_dummy()
        with patch("dummy.ventilation.time.time", return_value=100):
            dummy.set_manual(level=2, timer=60)

        with patch("dummy.ventilation.time.time", return_value=161):
            dummy.update()

        self.assertEqual(dummy.mode, "automatic")
