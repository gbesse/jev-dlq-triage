import unittest
from app import PREFIX, header_map
from review_core import InputError


class Contract(unittest.TestCase):
    def test_conflicting_context_is_not_last_write_wins(self):
        headers = [
            [PREFIX + "connector.name", "orders"],
            [PREFIX + "connector.name", "billing"],
            [PREFIX + "stage", "TRANSFORMATION"],
            [PREFIX + "exception.class.name", "Error"],
        ]
        with self.assertRaisesRegex(InputError, "conflicting_error_context"):
            header_map({"headers": headers})
        headers[1][1] = "orders"
        self.assertEqual(header_map({"headers": headers})["connector.name"], "orders")
