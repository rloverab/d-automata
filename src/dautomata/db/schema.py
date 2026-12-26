from couchdb3 import Database
from jsmin import jsmin

from dautomata.config.settings import Settings, settings
from dautomata.db.manager import CouchDBManager, create_manager_from_settings


def deploy_rounds_design_doc(db: Database) -> None:
    design = {
        "_id": "_design/rounds",
        "views": {
            "by-active-and-id": {
                "map": jsmin("""
function(doc) {
    if (doc.docType === 'round' && doc.active === true) {
        emit(doc._id, doc);
    }
}
                """)
            },
            "by-date": {
                "map": jsmin("""
function(doc) {
    if (doc.docType === 'round') {
        emit([doc.created_at, doc.symbol], {
            id: doc._id,
            symbol: doc.symbol,
            strategy: doc.strategy,
            wins: doc.wins,
            losses: doc.losses,
            net_pnl: doc.net_pnl,
            active: doc.active,
            close_reason: doc.close_reason
        });
    }
}
                """)
            },
            "summary-by-symbol": {
                "map": jsmin("""
function(doc) {
    if (doc.docType === 'round' && doc.active === false) {
        emit(doc.symbol, {
            rounds: 1,
            rounds_won: doc.wins >= doc.target_wins ? 1 : 0,
            net_pnl: doc.net_pnl || 0
        });
    }
}
                """),
                "reduce": jsmin("""
function(keys, values, rereduce) {
    var acc = { rounds: 0, rounds_won: 0, net_pnl: 0 };
    for (var i = 0; i < values.length; i++) {
        acc.rounds += values[i].rounds || 0;
        acc.rounds_won += values[i].rounds_won || 0;
        acc.net_pnl += values[i].net_pnl || 0;
    }
    acc.net_pnl = parseFloat(acc.net_pnl.toFixed(4));
    acc.round_winrate = acc.rounds > 0 ? parseFloat((acc.rounds_won / acc.rounds).toFixed(4)) : 0;
    return acc;
}
                """)
            },
        },
    }
    existing = db.get("_design/rounds")
    if existing and "_rev" in existing:
        design["_rev"] = existing["_rev"]
    db.save(design)


def deploy_trades_design_doc(db: Database) -> None:
    design = {
        "_id": "_design/trades",
        "views": {
            "by-date": {
                "map": jsmin("""
function(doc) {
    if (doc.docType === 'trade') {
        emit([doc.timestamp, doc.symbol], null);
    }
}
                """)
            },
            "count-by-result": {
                "map": jsmin("""
function(doc) {
    if (doc.docType === 'trade' && doc.result) {
        emit(doc.result, 1);
    }
}
                """),
                "reduce": "_count",
            },
            "stats-by-symbol": {
                "map": jsmin("""
function(doc) {
    if (doc.docType === 'trade' && doc.symbol && doc.result) {
        emit(doc.symbol, {
            trades: 1,
            win: doc.result === 'win' ? 1 : 0,
            loss: doc.result === 'loss' ? 1 : 0,
            draw: doc.result === 'draw' ? 1 : 0,
            profit: doc.profit || 0
        });
    }
}
                """),
                "reduce": jsmin("""
function(keys, values, rereduce) {
    var acc = { trades: 0, wins: 0, losses: 0, draws: 0, net_pnl: 0 };
    for (var i = 0; i < values.length; i++) {
        acc.trades += values[i].trades || 0;
        acc.wins += values[i].win || 0;
        acc.losses += values[i].loss || 0;
        acc.draws += values[i].draw || 0;
        acc.net_pnl += values[i].profit || 0;
    }
    acc.net_pnl = parseFloat(acc.net_pnl.toFixed(4));
    var decided = acc.wins + acc.losses;
    acc.winrate = decided > 0 ? parseFloat((acc.wins / decided).toFixed(4)) : 0;
    return acc;
}
                """)
            },
        },
    }
    existing = db.get("_design/trades")
    if existing and "_rev" in existing:
        design["_rev"] = existing["_rev"]
    db.save(design)


def initialize_database_schema(
    db: Database | None = None,
    manager: CouchDBManager | None = None,
    cfg: Settings = settings,
) -> Database:
    target_db = db
    if target_db is None:
        db_manager = manager or create_manager_from_settings(cfg)
        target_db = db_manager.get_db(cfg.DB_NAME)

    deploy_rounds_design_doc(target_db)
    deploy_trades_design_doc(target_db)
    return target_db