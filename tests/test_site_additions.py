import unittest

from scripts import iex_hist_daily_cache as iex


def pages(*tickers):
    return lambda url: "".join(f"<url><loc>https://example.com/stock/{t}</loc></url>" for t in tickers)


class SiteAdditionsTests(unittest.TestCase):
    def test_adds_only_companies_the_saved_list_lacks(self):
        self.assertEqual(iex._site_additions({"AAPL", "BRK.B"}, "u", pages("AAPL", "BRK-B", "NEWCO", "bad", "../X")), {"NEWCO"})

    def test_any_trouble_keeps_the_saved_list(self):
        def down(url):
            raise OSError("404")

        self.assertEqual(iex._site_additions({"AAPL"}, "u", down), set())
        self.assertEqual(iex._site_additions({"AAPL"}, "", pages("NEWCO")), set())

    def test_a_flood_of_unknown_tickers_is_ignored(self):
        many = [a + b + c for a in "ABCDEFGH" for b in "ABCDEFGH" for c in "ABCDEFGH"]
        self.assertEqual(iex._site_additions({"AAPL"}, "u", pages(*many)), set())


if __name__ == "__main__":
    unittest.main()
