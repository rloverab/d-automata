import pytest
from dautomata.core.settlement import classify_tick_outcome, settle_tick_contract

@pytest.mark.parametrize("d,spot,ex,expected", [
    ("CALL",100.0,100.0,"loss"), ("PUT",100.0,100.0,"loss"),
    ("CALL",100.0,100.01,"win"), ("CALL",100.0,99.99,"loss"),
    ("PUT",100.0,99.99,"win"),   ("PUT",100.0,100.01,"loss"),
])
def test_classify(d,spot,ex,expected):
    assert classify_tick_outcome(d,spot,ex)==expected

def test_tie_loses_stake():
    for d in ("CALL","PUT"):
        s=settle_tick_contract(d,2601.7,2601.7,1.98,90.0)
        assert s.result=="loss" and s.profit==-1.98

def test_win_profit_live_rounding():
    assert settle_tick_contract("CALL",100,101,1.98,90.0).profit==1.78
    assert settle_tick_contract("PUT",100,99,8.84,90.0).profit==7.96

def test_invalid():
    with pytest.raises(ValueError): classify_tick_outcome("DIGITEVEN",100,100)
    with pytest.raises(ValueError): settle_tick_contract("CALL",100,101,0.0,90.0)