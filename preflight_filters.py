"""Valida las cadenas de filtros del perfil sin arrancar el motor ni tocar Deriv/CouchDB."""
from dautomata.core.ensemble import load_ensemble_config
from dautomata.filters.factory import build_filters, load_filters_config

PROFILE = "v100_test_4"

cfg = load_filters_config(profile=PROFILE)
ens = load_ensemble_config(profile=PROFILE)
targets = sorted(set(cfg.per_strategy) | {e.name for e in (ens.strategies if ens else [])})

ok = True
for name in targets:
    specs = cfg.resolve(name)
    try:
        chain = build_filters([s.model_dump() for s in specs])
        print(f"OK   {name}: {[type(f).__name__ for f in chain]}")
    except Exception as exc:
        ok = False
        print(f"FAIL {name}: {exc}")

raise SystemExit(0 if ok else 1)