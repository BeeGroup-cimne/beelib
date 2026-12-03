from cassandra.auth import PlainTextAuthProvider
from cassandra.cluster import Cluster, NoHostAvailable
from cassandra.concurrent import execute_concurrent_with_args
from cassandra.policies import DCAwareRoundRobinPolicy, ExponentialReconnectionPolicy
from cassandra.query import SimpleStatement
from cassandra import ConsistencyLevel
from cassandra import OperationTimedOut, ReadTimeout, WriteTimeout, Unauthorized
import datetime
import logging
import time
import uuid
import weakref

from beelib.beeretry import retry_with_backoff

# La politica de reconnexio del Cluster ja manté les connexions vives entre
# nodes; aixo cobreix nomes el moment en que NO hi ha cap node disponible
# (reinici/rotacio del cluster) en fer connect() o una query concreta.
CASSANDRA_TRANSIENT_EXCEPTIONS = (NoHostAvailable, OperationTimedOut, ReadTimeout, WriteTimeout)

logger = logging.getLogger(__name__)
SAVE_ATTEMPTS = 4          # intents d'inserció (el primer i tres reintents)
SAVE_RETRY_DELAY = 1       # segons abans del primer reintent; es dobla cada vegada


class CassandraSaveError(Exception):
    """Alguna fila no s'ha pogut desar: qui crida ho ha de saber."""


def get_session(cassandra_connection, **retry_kwargs):
    """retry_kwargs es passa tal qual a retry_with_backoff (attempts,
    base_delay, max_delay, factor, jitter, on_retry) per l'intent de connexio;
    si no se'n passa cap s'apliquen els valors per defecte.
    """
    if cassandra_connection['auth']['active'] == "true":
        auth_provider = PlainTextAuthProvider(
            username=cassandra_connection['auth']['username'],
            password=cassandra_connection['auth']['password']
        )
    else:
        auth_provider = None
    cluster = Cluster(
        cassandra_connection['connection']['contact_points'],
        load_balancing_policy=DCAwareRoundRobinPolicy(
            local_dc=cassandra_connection['connection']['local_dc']
        ),
        port=cassandra_connection['connection']['port'],
        auth_provider=auth_provider,
        connect_timeout=10,
        protocol_version=5,
        reconnection_policy=ExponentialReconnectionPolicy(base_delay=1, max_delay=15),
    )
    session = retry_with_backoff(cluster.connect, exceptions=CASSANDRA_TRANSIENT_EXCEPTIONS, **retry_kwargs)
    return session, cluster


def __create_table__(session, table_name, options):
    """
        table_name = name of table
        options = {
                    'partition_rows': {
                        'rows': ['uri', 'mes'],
                        'types': ['text', 'int']
                    },
                    'sort_row': {
                        'rows': ['timestamp', 'tag'],
                        'types': ['timestamp', 'int']
                    },
                    'columns': {
                        'column_name': ['column', 'column', 'all'],
                    },
                    'comment': 'text opcional que es desa al comentari de la taula'
                }
    """
    row_def = options['partition_rows']['rows'] + options['sort_row']['rows']
    type_def = options['partition_rows']['types'] + options['sort_row']['types']
    rows = ",".join([f"{x[0]} {x[1]}" for x in zip(row_def, type_def)])
    colum_def = [k for k, _ in options['columns'].items()]
    columns = ",".join([f"{c} map<text, text>" for c in colum_def])
    partition_keys = ",".join(options['partition_rows']['rows'])
    sort_keys = ",".join(options['sort_row']['rows'])
    clustering_order = ",".join(f"{x} DESC" for x in options['sort_row']['rows'])
    comment = ""
    if options.get('comment'):
        escaped = options['comment'].replace("'", "''")        # CQL escapa la cometa simple duplicant-la
        comment = f" AND comment = '{escaped}'"
    query_create_taula = f"""
        CREATE TABLE IF NOT EXISTS {table_name}(
            {rows},
            {columns},
            PRIMARY KEY (({partition_keys}), {sort_keys})
        ) WITH CLUSTERING ORDER BY ({clustering_order}){comment};
    """
    try:
        session.execute(query_create_taula)
    except Exception as e:
        logger.error(f"Error creating table {table_name}: {e}", extra={"cloudwatch": True})


LOCK_KEYSPACE = "beelib"            # keyspace propi: un cop per clúster, des d'un sol client (`create_lock_table`)
LOCK_TABLE = "table_locks"
LOCK_KEY = "schema"                 # un sol pany per a tot el clúster: mai dos canvis d'esquema alhora
LOCK_TTL_SECONDS = 60               # si qui crea mor, el pany caduca sol
LOCK_WAIT_SECONDS = 120             # espera màxima d'un altre procés abans de donar l'intent per fallat
LOCK_POLL_SECONDS = 0.5

# {session: {taula: metadades amb què es va donar per llesta}}. Si la taula s'esborra o es torna a crear, el driver canvia
# l'objecte de metadades i es torna a comprovar.
_ready_tables = weakref.WeakKeyDictionary()


def create_lock_table(session, replication):
    """Un sol cop per clúster i des d'UN SOL client: la taula que serialitza la creació de totes les altres.
    `replication`: la del keyspace, p. ex. `{'class': 'NetworkTopologyStrategy', 'dc1': '3'}`."""
    session.execute(f"CREATE KEYSPACE IF NOT EXISTS {LOCK_KEYSPACE} WITH replication = {dict(replication)}")
    session.execute(f"CREATE TABLE IF NOT EXISTS {LOCK_KEYSPACE}.{LOCK_TABLE} (name text PRIMARY KEY, owner text)")


def _table_metadata(session, keyspace, table):
    keyspace_meta = session.cluster.metadata.keyspaces.get(keyspace)
    return keyspace_meta.tables.get(table) if keyspace_meta else None


def _table_exists(session, keyspace, table):
    return session.execute("SELECT table_name FROM system_schema.tables WHERE keyspace_name = %s AND table_name = %s",
                           (keyspace, table)).one() is not None


def _wait_schema_agreement(session):
    if not session.cluster.control_connection.wait_for_schema_agreement():
        raise OperationTimedOut("Cassandra schema agreement not reached")


def ensure_table(session, table_name, options):
    """Garanteix que la taula existeix i que es pot escriure-hi, creant-la un sol cop encara que molts processos la
    necessitin alhora: amb creacions simultànies, Cassandra dona per bones escriptures que després desapareixen.

    El cas normal (taula ja comprovada) només mira memòria. Si no, qui agafa el pany del clúster la crea i espera
    l'acord d'esquema; la resta espera que el pany quedi lliure. Sense la taula de panys (o sense permís) es crea com
    abans i queda un error al log."""
    if "." not in table_name:
        __create_table__(session, table_name, options)
        return
    keyspace, table = table_name.lower().split(".", 1)
    ready = _ready_tables.setdefault(session, {})
    current = _table_metadata(session, keyspace, table)
    if current is not None and ready.get(table_name) is current:
        return
    unlocked = None
    if _table_metadata(session, LOCK_KEYSPACE, LOCK_TABLE) is None and not _table_exists(session, LOCK_KEYSPACE,
                                                                                        LOCK_TABLE):
        unlocked = f"{LOCK_KEYSPACE}.{LOCK_TABLE} does not exist"
    else:
        try:
            _create_with_lock(session, keyspace, table, table_name, options)
        except Unauthorized as e:
            unlocked = f"no permission on {LOCK_KEYSPACE}.{LOCK_TABLE} ({e})"
    if unlocked and not _table_exists(session, keyspace, table):
        logger.error(f"{unlocked}: creating {table_name} without lock", extra={"cloudwatch": True})
        __create_table__(session, table_name, options)
    current = _table_metadata(session, keyspace, table)
    if current is not None:
        ready[table_name] = current


def _create_with_lock(session, keyspace, table, table_name, options):
    lock = f"{LOCK_KEYSPACE}.{LOCK_TABLE}"
    read_lock = SimpleStatement(f"SELECT owner FROM {lock} WHERE name = %s", consistency_level=ConsistencyLevel.SERIAL)
    owner = uuid.uuid4().hex
    deadline = time.monotonic() + LOCK_WAIT_SECONDS
    while True:
        # Amb molts processos competint, llegir o agafar el pany pot fallar ("CAS operation result is unknown"): es torna a
        # provar aquí, sense gastar els intents del desat.
        try:
            holder = session.execute(read_lock, (LOCK_KEY,)).one()
            if holder is not None and holder.owner == owner:
                break                   # l'INSERT va fallar però sí que s'havia aplicat: el pany és nostre
            # Taula visible i ningú creant res: llesta. Amb el pany agafat, pot ser que encara s'estigui propagant.
            if holder is None:
                if _table_exists(session, keyspace, table):
                    _wait_schema_agreement(session)
                    return
                if session.execute(f"INSERT INTO {lock} (name, owner) VALUES (%s, %s) IF NOT EXISTS "
                                   f"USING TTL {LOCK_TTL_SECONDS}", (LOCK_KEY, owner)).was_applied:
                    break
        except Unauthorized:
            raise
        except Exception as e:
            logger.warning(f"Could not take the table lock, trying again: {e}")
        if time.monotonic() > deadline:
            raise OperationTimedOut(f"Timed out waiting for the creation of {table_name}")
        time.sleep(LOCK_POLL_SECONDS)
    try:
        if not _table_exists(session, keyspace, table):     # algú l'ha creada entre la comprovació i el pany
            __create_table__(session, table_name, options)
            logger.info(f"Created table {table_name}", extra={"cloudwatch": True})
        _wait_schema_agreement(session)
        if not _table_exists(session, keyspace, table):
            raise CassandraSaveError(f"Table {table_name} could not be created")
    finally:
        try:
            session.execute(f"DELETE FROM {lock} WHERE name = %s IF owner = %s", (LOCK_KEY, owner))
        except Exception as e:          # el pany caduca sol (TTL)
            logger.warning(f"Could not release the table lock: {e}")


def save_to_cassandra(documents, table_name, session, options):
    key_columns = [k for k, _ in options['columns'].items()]
    table_columns = options['partition_rows']['rows'] + options['sort_row']['rows'] + key_columns
    keys_query = ",".join(table_columns)
    rows_values = ",".join(["?" for _ in table_columns])
    insert_query = f"""
        INSERT INTO {table_name}
            ({keys_query})
        VALUES ({rows_values})
    """
    docs = []
    for doc in documents:
        keys = options['partition_rows']['rows'] + options['sort_row']['rows']
        col_map = options['columns']
        l = []
        for key in keys:
            l.append(doc.pop(key))
        for col, fields in col_map.items():
            col_value = {}
            for field in fields:
                if field == 'all':
                    col_value = doc
                    break
                else:
                    if field in doc:
                        col_value[field] = doc[field]
            l.append(col_value)
        docs.append(tuple(l))
    _insert_with_retries(session, insert_query, docs, table_name, options)


def _insert_with_retries(session, insert_query, docs, table_name, options):
    """Insereix `docs` i reintenta només les files que fallen (els INSERT són idempotents). Si al final en queda alguna,
    ho escriu al log i aixeca `CassandraSaveError`."""
    pending, error, delay = docs, None, SAVE_RETRY_DELAY
    for attempt in range(1, SAVE_ATTEMPTS + 1):
        try:
            ensure_table(session, table_name, options)
            insert_q = session.prepare(insert_query)
            results = execute_concurrent_with_args(session, insert_q, pending, concurrency=100,
                                                   raise_on_first_error=False)
            failed = [(doc, result) for doc, (success, result) in zip(pending, results) if not success]
            pending = [doc for doc, _ in failed]
            error = failed[-1][1] if failed else None
        except Exception as e:
            error = e
        if error is None:
            return
        if attempt < SAVE_ATTEMPTS:
            logger.warning(f"Cassandra insert into {table_name} failed for {len(pending)} row(s), "
                           f"attempt {attempt}/{SAVE_ATTEMPTS}: {error}")
            time.sleep(delay)
            delay *= 2
    logger.error(f"Cassandra insert into {table_name} lost {len(pending)} row(s): {error}",
                 extra={"cloudwatch": True})
    raise CassandraSaveError(f"{len(pending)} row(s) not saved into {table_name}: {error}")


def __parse_query_parameters__(parameter):
    if isinstance(parameter, int):
        return parameter
    elif isinstance(parameter, str):
        return f"'{parameter}'"
    elif isinstance(parameter, datetime.datetime):
        return f"'{parameter.strftime('%Y-%m-%d %H:%M:%S')}'"
    else:
        raise TypeError(f"Parameter type '{type(parameter)}' is not supported")


def get_cassandra_data(
        table_name, fix_key, start_key, end_key,
        sort_key_start, sort_key_end, session, batch_size=10000, **retry_kwargs):
    """
    :param table_name: name of the Cassandra table
    :param fix_key: {"key1": "val", "key2": 2} - partition key fields with fixed values
    :param start_key: {"year": 2023} - range partition key start (int), or None
    :param end_key: {"year": 2024} - range partition key end (int), must have same key as start_key
    :param sort_key_start: {"ts": 1234567890} - clustering key lower bound (int or datetime)
    :param sort_key_end: {"ts": 1234567890} - clustering key upper bound (int or datetime)
    :param session: Cassandra session
    :param batch_size: number of rows per batch (default 10000)
    :param retry_kwargs: passed as-is to retry_with_backoff (attempts, base_delay,
        max_delay, factor, jitter, on_retry) for each page fetched; defaults apply
        if none are given
    :return: generator of row batches (list of dicts)
    """
    if bool(start_key) != bool(end_key):
        raise ValueError("start_key and end_key must both be provided or both be None")
    if start_key and end_key:
        k_start = list(start_key.keys())[0]
        k_end = list(end_key.keys())[0]
        if k_start != k_end:
            raise ValueError(
                f"start_key and end_key must have the same key, got '{k_start}' and '{k_end}'"
            )
    if bool(sort_key_start) != bool(sort_key_end):
        raise ValueError("sort_key_start and sort_key_end must both be provided or both be None")
    if sort_key_start and sort_key_end:
        k_sort_start = list(sort_key_start.keys())[0]
        k_sort_end = list(sort_key_end.keys())[0]
        if k_sort_start != k_sort_end:
            raise ValueError(
                f"sort_key_start and sort_key_end must have the same key, "
                f"got '{k_sort_start}' and '{k_sort_end}'"
            )
    requests_db = []
    if start_key and end_key:
        k, sv = list(start_key.items())[0]
        k2, ev = list(end_key.items())[0]
        for x in range(sv, ev):
            curr_req = {k: {"v": v} for k, v in fix_key.items()}
            curr_req[k] = {"v": x}
            requests_db.append(curr_req)
        curr_req = {k: {"v": v} for k, v in fix_key.items()}
        curr_req[k] = {"v": ev}
        requests_db.append(curr_req)
        requests_db[0].update({
            f"__sort_{k}_start": {"v": v, "op": ">=", "col": k}
            for k, v in sort_key_start.items()
        })
        requests_db[-1].update({
            f"__sort_{k}_end": {"v": v, "op": "<=", "col": k}
            for k, v in sort_key_end.items()
        })
    else:
        requests_db.append(fix_key)

    session.default_fetch_size = batch_size
    current_batch = []
    for req in requests_db:
        if req:
            conditions = [
                f"{v.get('col', k)} {v['op'] if 'op' in v else '='} {__parse_query_parameters__(v['v'])}"
                for k, v in req.items()
            ]
            query = f"SELECT * FROM {table_name} WHERE {' AND '.join(conditions)};"
        else:
            query = f"SELECT * FROM {table_name};"

        statement = SimpleStatement(query, fetch_size=batch_size)
        result_set = retry_with_backoff(session.execute, statement, exceptions=CASSANDRA_TRANSIENT_EXCEPTIONS,
                                         **retry_kwargs)
        while True:
            for row in result_set.current_rows:
                d = row._asdict()
                info = d.pop("info")
                d.update(info)
                current_batch.append(d)
                if len(current_batch) == batch_size:
                    yield current_batch
                    current_batch = []
            if result_set.paging_state:
                result_set = retry_with_backoff(session.execute, statement, paging_state=result_set.paging_state,
                                                 exceptions=CASSANDRA_TRANSIENT_EXCEPTIONS, **retry_kwargs)
            else:
                break
    if current_batch:
        yield current_batch
