import unittest
from q2 import evidence, explain


def observed(a, b):
    return dict(medians=[a,b], closes=[a,b], independent=dict(pairs=80, unchanged=25, median=1),
                peers=[dict(support=70,votes=80),dict(support=70,votes=80)])


class EvidenceTests(unittest.TestCase):
    def test_split_does_not_manufacture_a_purchase(self):
        rows=[(str(i),100,100000,1000,200000,"jump") for i in range(30)]
        item=observed(1000_000_000,200_000_000)
        self.assertIsNone(evidence(rows,item,1,"unknown"))
        self.assertEqual(evidence(rows,item,10,"482480100"),"issuer_split")
        base=dict(change=3000000,positions=30,held=30,up=0,down=0,flat=0,exited=0,
                  quantity=0,price=0,unattributed=300000000)
        new,_,_=explain({"482480100":rows},{"482480100":item},base)
        self.assertEqual((new["up"],new["flat"],new["price"],new["quantity"]),(0,30,300000000,0))

    def test_subsequent_split_normalizes_both_price_checks_only(self):
        rows=[(str(i),100,40000,100,80000,"jump")for i in range(30)]
        item=observed(400_000_000,800_000_000)
        item["closes"]=[100_000_000,200_000_000]
        self.assertEqual(evidence(rows,item,1,"22788C105"),"two_closes")
        self.assertIsNone(evidence(rows,item,1,"other"))
        item["independent"]["pairs"]=0
        self.assertIsNone(evidence(rows,item,1,"22788C105"))

    def test_single_endpoint_and_price_dispute_are_separate(self):
        base=dict(change=5200,positions=2,held=2,up=0,down=0,flat=0,exited=0,
                  quantity=0,price=0,unattributed=520000)
        rows={"84615Q103":[("A",0,0,100,5000,"thin")],"other":[("B",100,1000,101,1200,"price")]}
        new,audit,_=explain(rows,{k:observed(None,None) for k in rows},base)
        self.assertEqual(new["boundary"],500000)
        self.assertEqual(new["unattributed"],20000)
        self.assertEqual(audit["totals"]["remaining_count"],1)
        self.assertEqual(new["up"],0)

    def test_honeywell_reversal_cannot_be_counted_twice(self):
        base=dict(change=50,positions=1,held=1,up=0,down=1,flat=0,exited=1,
                  quantity=-50000,price=0,unattributed=55000)
        rows={"438516106":[("A",10,500,0,0,"legacy")],"438516205":[("A",0,0,5,550,"thin")]}
        new,_,_=explain(rows,{k:observed(None,None) for k in rows},base)
        self.assertEqual((new["boundary"],new["down"],new["quantity"],new["unattributed"]),(5000,0,0,0))


if __name__=="__main__":
    unittest.main()
