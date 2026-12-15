import unittest

from demo_superagent1.quotes import find_quote as legacy_find_quote
from fes_shared.quotes import find_quote


class SharedQuoteTests(unittest.TestCase):
    def test_sa1_compatibility_import_uses_the_same_implementation(self):
        self.assertIs(legacy_find_quote, find_quote)

    def test_exact_continuous_quotes_allow_duplicates(self):
        self.assertEqual(find_quote({'title': '公告', 'body': '公告，公告'}, '公告'), '公告')

    def test_limited_equivalence_returns_original_characters(self):
        self.assertEqual(find_quote({'body': 'Annual “report” is due.'}, 'annual "report"'), 'Annual “report”')

    def test_equivalent_ambiguity_and_partial_word_or_number_are_rejected(self):
        for message, quote in (({'title': 'Annual report', 'body': 'Annual report'}, 'annual report'),
                               ({'body': 'reporting'}, 'report'), ({'body': '12.5%'}, '12'),
                               ({'body': 'A report'}, '   ')):
            with self.subTest(message=message, quote=quote):
                self.assertIsNone(find_quote(message, quote))
