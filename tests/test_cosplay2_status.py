import unittest

from app.cosplay2_status import parse_applications_payload


class Cosplay2StatusPayloadTest(unittest.TestCase):
    def _application_url(self, event_url: str) -> str:
        applications = parse_applications_payload(
            {
                "events": [{"id": "42", "hostname": event_url, "title": "TulaFest"}],
                "data": [{"id": "42", "r_id": "768831", "status": "pending"}],
            }
        )
        self.assertEqual(len(applications), 1)
        return applications[0].event_url

    def test_adds_cosplay2_to_short_event_hostname(self) -> None:
        self.assertEqual(
            self._application_url("http://tulafest.ru"),
            "http://tulafest.cosplay2.ru/requests/768831",
        )

    def test_keeps_full_cosplay2_event_hostname(self) -> None:
        self.assertEqual(
            self._application_url("https://tulafest.cosplay2.ru"),
            "https://tulafest.cosplay2.ru/requests/768831",
        )


if __name__ == "__main__":
    unittest.main()
