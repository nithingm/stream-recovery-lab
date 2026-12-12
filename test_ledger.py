import unittest
from benchmark import verify, amount


class LedgerTests(unittest.TestCase):
    def test_exact_identity(self):
        rows=[(1,amount(1)), (2,amount(2))]
        total=sum(x[1] for x in rows)
        self.assertEqual(len(verify(rows,(2,total),2)),64)
        for bad in (rows[:1], rows*2, [(1,amount(2)),(2,amount(1))], [rows[0],rows[0]]):
            with self.assertRaises(RuntimeError):
                verify(bad,(2,total),2)
        with self.assertRaises(RuntimeError):
            verify(rows,(2,total+1),2)
