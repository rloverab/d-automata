from derivpy import Tick
from dautomata.core.models import Signal
from dautomata.strategies.base import Strategy
from dautomata.backtest import BacktestConfig, BacktestEngine

E0 = 1_700_000_000
def make_ticks(n, bumps=None):
    bumps = bumps or {}
    return [Tick(symbol="1HZ100V", epoch=E0+i, quote=float(bumps.get(i,100.0))) for i in range(n)]
class Scripted(Strategy):
    def __init__(s,script): s.script=script
    def get_signal(s,data,duration=10,duration_unit="t",inverted_signal=False,**kw):
        i=len(data)-1
        if i in s.script:
            d,du=s.script[i]; return Signal(direction=d,duration=du,duration_unit="t",extras={"i":i})
        return None
def cfg(**kw):
    d=dict(symbol="1HZ100V",duration=3,initial_capital=40.0,round_allocation=10.0,
           min_bet=0.35,max_trades=2,target_wins=1,payout_pct=90.5,warmup_ticks=50,max_buffer_size=3600)
    d.update(kw); return BacktestConfig(**d)
def run(script,ticks,**kw): return BacktestEngine(cfg(**kw),Scripted(script),ticks=ticks).run()

def test_tie_call_es_loss_y_consume_paso():
    r=run({60:("CALL",3),80:("CALL",3)}, make_ticks(120,{84:101.0}))  # exit64==entry61 -> empate
    t0,t1=r.trades
    assert t0.result=="loss" and t0.pnl==-3.22
    assert [t.stake for t in r.trades]==[3.22,6.78]      # escalera tras pérdida
    assert r.round_details[0].results==["loss","win"]

def test_tie_put_es_loss():
    r=run({60:("PUT",3)}, make_ticks(120))               # todo plano -> empate PUT
    assert r.trades[0].result=="loss" and r.trades[0].pnl==-3.22

def test_tres_ties_cierran_ronda_v100():
    c=dict(round_allocation=15.0,max_trades=3,target_wins=1,payout_pct=90.0,initial_capital=10000.0)
    r=run({60:("PUT",3),80:("PUT",3),100:("PUT",3)}, make_ticks(140), **c)
    assert [t.stake for t in r.trades]==[1.98,4.18,8.84]
    assert all(t.result=="loss" for t in r.trades)
    assert r.round_details[0].close_reason=="MAX_TRADES_REACHED"
    assert r.round_details[0].net_pnl==-15.0

def test_empate_cuenta_para_cooldown():
    r=run({60:("CALL",3),80:("CALL",3),100:("CALL",3)}, make_ticks(140),
          use_cooldown=True,cooldown_threshold=2,cooldown_omissions=1)
    # dos empates consecutivos (64,84 planos) deben activar cooldown como dos losses
    assert r.trades[0].result=="loss" and r.trades[1].result=="loss"