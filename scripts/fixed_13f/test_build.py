import unittest
from build import bridge, merge, select


class HistoryTests(unittest.TestCase):
    def test_only_last_full_plus_new_additions(self):
        def row(key, kind="", n=0):
            return dict(a=key,kind="13F-HR/A" if kind else "13F-HR",am=kind,
                        num=n,day="2026-11-15",n=2,lines=2,v=50,total=50,conf="N")
        rows=[row("original"),row("full","RESTATEMENT",1),row("add","NEW HOLDINGS",2)]
        self.assertEqual(select(rows[::-1]),["full","add"])
        self.assertEqual(select(rows + [row("duplicate","NEW HOLDINGS",2)]),[])
        self.assertEqual(select([rows[2]]),[])
        self.assertEqual(select([dict(rows[0],conf="Y")]),[])
        self.assertEqual(select([dict(rows[0],total=42)]),[])
        self.assertEqual(select([rows[0],row("conflict")]),[])
        self.assertEqual(merge([{"a":1},{"b":2}]),{"a":1,"b":2})
        self.assertIsNone(merge([{"a":1},{"a":2}]))

    def test_share_price_and_reversal(self):
        self.assertEqual(bridge(184289699,6055759509,184289699,10309165762),(0,425340625300))
        self.assertEqual(bridge(0,0,5,50),(5000,0))
        self.assertEqual(bridge(5,50,0,0),(-5000,0))
        self.assertEqual(bridge(5,50,6,48),(1000,-1200))
        self.assertEqual(bridge(6,48,5,50),(-800,1000))
        self.assertEqual(bridge(3,10,4,12),(333,-133))


if __name__ == "__main__":
    unittest.main()
