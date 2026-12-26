import logging
from couchdb3 import Database, Server
from couchdb3.exceptions import NotFoundError

from dautomata.config.settings import Settings

logger = logging.getLogger(__name__)


class CouchDBManager:
    def __init__(
        self,
        url: str,
        port: int | None = None,
        username: str | None = None,
        password: str | None = None,
    ) -> None:
        clean_url = url.rstrip("/")
        if username and password:
            if port is not None:
                self.server = Server(clean_url, port=port, user=username, password=password)
            else:
                self.server = Server(clean_url, user=username, password=password)
        else:
            if port is not None:
                self.server = Server(clean_url, port=port)
            else:
                self.server = Server(clean_url)

    def get_db(self, db_name: str) -> Database:
        if not db_name:
            raise ValueError("db_name no puede estar vacío")
        if db_name in self.server:
            return self.server[db_name]
        return self.server.create(db_name)

    def delete_db(self, db_name: str) -> bool:
        try:
            return bool(self.server.delete(db_name))
        except NotFoundError as exc:
            logger.warning("Base de datos '%s' no encontrada al eliminar: %s", db_name, exc)
            return False


def create_manager_from_settings(cfg: Settings) -> CouchDBManager:
    return CouchDBManager(
        url=cfg.DB_CONN_URL,
        port=cfg.DB_CONN_PORT,
        username=cfg.DB_CONN_USER,
        password=cfg.DB_CONN_PASSWORD,
    )