"""Tests for RDH column parsing. Run from tools/: python -m unittest sources.test_rdh"""

import unittest

from sources.rdh import parse_columns


class ParseColumnsTest(unittest.TestCase):
    def test_style_a_statewide_and_house(self):
        headers = ["GEOID20", "STATEFP", "PRECINCTID", "VAP_MOD",
                   "G24PREDHAR", "G24PRERTRU", "G24PRELOLI",
                   "G24USSDALL", "G24USSRCRU",
                   "GCON02DFIL", "GCON02RCRE", "GCON03RSEL",
                   "GSL002DWAS", "GSU06DALV", "GCCA7DMUL"]
        self.assertEqual(parse_columns(headers), {
            "E_24_PRES": [(4, "Dem"), (5, "Rep"), (6, None)],
            "E_24_SEN": [(7, "Dem"), (8, "Rep")],
            "E_24_CONG": [(9, "Dem"), (10, "Rep"), (11, "Rep")],
        })

    def test_style_b(self):
        headers = ["GEOID20", "PREDEM24", "PREREP24", "PRECON24", "USHDEM24", "WSADEM24"]
        self.assertEqual(parse_columns(headers), {
            "E_24_PRES": [(1, "Dem"), (2, "Rep"), (3, None)],
            "E_24_CONG": [(4, "Dem")],
        })

    def test_house_only_needs_year(self):
        with self.assertRaises(ValueError):
            parse_columns(["GEOID20", "GCON01DLAN"])
        self.assertEqual(parse_columns(["GEOID20", "GCON01DLAN"], year="2024"),
                         {"E_24_CONG": [(1, "Dem")]})

    def test_mixed_years(self):
        # Each statewide column carries its own year...
        self.assertEqual(parse_columns(["G22GOVDABC", "G24PREDHAR"]),
                         {"E_22_GOV": [(0, "Dem")], "E_24_PRES": [(1, "Dem")]})
        # ...but year-less House columns are then ambiguous.
        with self.assertRaises(ValueError):
            parse_columns(["G22GOVDABC", "G24PREDHAR", "GCON01DLAN"])

    def test_extra_offices(self):
        self.assertEqual(parse_columns(["G24JUSDDON"], offices={"JUS": "SCJ"}),
                         {"E_24_SCJ": [(0, "Dem")]})


if __name__ == "__main__":
    unittest.main()
