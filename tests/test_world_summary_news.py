import sys
import unittest
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import build_world_summary as summary


class FakeResponse:
    def __init__(self, content):
        self.content = content

    def raise_for_status(self):
        return None


class FakeSession:
    def __init__(self, response=None, error=None):
        self.response = response
        self.error = error

    def get(self, url, timeout):
        if self.error:
            raise self.error
        return self.response


class NewsSourceTests(unittest.TestCase):
    def test_only_matching_free_publishers_and_safe_links_are_returned(self):
        feed = """<?xml version="1.0"?>
        <rss><channel>
          <item><title>NHKの経済ニュース</title>
            <link>https://news.google.com/rss/articles/nhk-1</link>
            <source>NHK</source></item>
          <item><title>NHKの金融ニュース</title>
            <link>https://www.nhk.or.jp/news/market/1</link>
            <source>NHK</source></item>
          <item><title>Reutersの市場ニュース</title>
            <link>https://news.google.com/rss/articles/reuters-1</link>
            <source>Reuters</source></item>
          <item><title>偽サイトの経済ニュース</title>
            <link>https://example.com/news/1</link>
            <source>NHK</source></item>
          <item><title>HTTPのニュース</title>
            <link>http://www.nhk.or.jp/news/1</link>
            <source>NHK</source></item>
        </channel></rss>""".encode("utf-8")
        session = FakeSession(FakeResponse(feed))

        items = summary.fetch_news_items(session, "NHKニュース", ["https://feed.example/rss"])

        self.assertEqual(len(items), 2)
        self.assertEqual(items[0]["title"], "NHKの経済ニュース")
        self.assertEqual(items[1]["title"], "NHKの金融ニュース")

    def test_provider_configuration_excludes_reuters_and_bloomberg(self):
        self.assertEqual(set(summary.NEWS_SOURCES), {"NHKニュース", "みんかぶ", "株探"})

    def test_malformed_or_nonstandard_links_are_rejected(self):
        self.assertFalse(summary.is_allowed_news_link("https://[::1", "NHKニュース"))
        self.assertFalse(summary.is_allowed_news_link("https://nhk.or.jp:8443/news", "NHKニュース"))
        self.assertFalse(summary.is_allowed_news_link("https://user@nhk.or.jp/news", "NHKニュース"))

    def test_publisher_names_are_matched_as_source_labels(self):
        self.assertTrue(summary.is_allowed_news_source("NHK NEWS WEB", "NHKニュース"))
        self.assertFalse(summary.is_allowed_news_source("NotNHK", "NHKニュース"))

    def test_fetch_failure_does_not_expose_transport_details_in_page_data(self):
        session = FakeSession(error=requests.ConnectionError("private transport detail"))

        items = summary.fetch_news_items(session, "NHKニュース", ["https://feed.example/rss"])

        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["title"], "現在、ニュースを取得できませんでした。")
        self.assertNotIn("private transport detail", items[0]["title"])


if __name__ == "__main__":
    unittest.main()
