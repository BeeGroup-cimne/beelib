"""beecassandra: `__create_table__` amb el comentari opcional de la taula."""
import unittest
from unittest.mock import MagicMock, patch

from tests import _setup  # noqa: F401
from beelib import beecassandra

OPTIONS = {
    'partition_rows': {'rows': ['pk'], 'types': ['int']},
    'sort_row': {'rows': ['id'], 'types': ['text']},
    'columns': {'info': ['all']},
}


def create(options):
    session = MagicMock()
    beecassandra.__create_table__(session, "ks.t", options)
    return " ".join(session.execute.call_args.args[0].split())


class CreateTableTests(unittest.TestCase):
    def test_without_comment_the_statement_is_the_one_of_always(self):
        self.assertTrue(create(OPTIONS).endswith("WITH CLUSTERING ORDER BY (id DESC);"))
        self.assertNotIn("comment", create(OPTIONS))

    def test_empty_comment_is_ignored(self):
        self.assertNotIn("comment", create({**OPTIONS, "comment": ""}))

    def test_comment_is_added_to_the_table(self):
        self.assertTrue(create({**OPTIONS, "comment": "buckets=4096"})
                        .endswith("WITH CLUSTERING ORDER BY (id DESC) AND comment = 'buckets=4096';"))

    def test_a_single_quote_in_the_comment_is_escaped(self):
        self.assertIn("comment = 'it''s';", create({**OPTIONS, "comment": "it's"}))

    def test_primary_key_and_columns_do_not_change(self):
        query = create({**OPTIONS, "comment": "x"})
        self.assertIn("pk int,id text, info map<text, text>", query)
        self.assertIn("PRIMARY KEY ((pk), id)", query)


class SaveErrorsTests(unittest.TestCase):
    def save(self, *outcomes):
        """`outcomes`: el que torna cada crida a execute_concurrent_with_args."""
        docs = [{"pk": 0, "id": "a"}, {"pk": 0, "id": "b"}]
        with patch.object(beecassandra, "execute_concurrent_with_args", side_effect=list(outcomes)) as execute, \
                patch.object(beecassandra, "ensure_table"), patch.object(beecassandra.time, "sleep"):
            beecassandra.save_to_cassandra(docs, "ks.t", MagicMock(), OPTIONS)
        return execute

    def test_only_the_failed_rows_are_retried(self):
        execute = self.save([(True, None), (False, Exception("timeout"))], [(True, None)])
        self.assertEqual(execute.call_count, 2)
        self.assertEqual([doc[1] for doc in execute.call_args_list[1].args[2]], ["b"])

    def test_it_logs_and_raises_when_a_row_cannot_be_saved(self):
        failure = [(True, None), (False, Exception("timeout"))]
        with self.assertLogs(beecassandra.logger, "ERROR") as logs, \
                self.assertRaises(beecassandra.CassandraSaveError):
            self.save(failure, *[[(False, Exception("timeout"))]] * (beecassandra.SAVE_ATTEMPTS - 1))
        self.assertIn("lost 1 row(s)", logs.output[-1])

    def test_an_exception_of_the_whole_call_is_retried_too(self):
        execute = self.save(Exception("no host"), [(True, None), (True, None)])
        self.assertEqual(execute.call_count, 2)


class FakeCassandra:
    """Sessió amb taules i el pany en memòria."""

    def __init__(self, tables=(beecassandra.LOCK_TABLE,)):
        self.tables, self.lock, self.statements = {t: object() for t in tables}, None, []
        self.cluster = MagicMock()
        self.locks = {beecassandra.LOCK_TABLE: object()} if beecassandra.LOCK_TABLE in tables else {}
        self.cluster.metadata.keyspaces = {"ks": MagicMock(tables=self.tables),
                                           beecassandra.LOCK_KEYSPACE: MagicMock(tables=self.locks)}
        self.cluster.control_connection.wait_for_schema_agreement.return_value = True

    def execute(self, statement, params=None):
        query = " ".join(getattr(statement, "query_string", statement).split())
        self.statements.append(query)
        result = MagicMock()
        if "system_schema.tables" in query:
            tables = self.locks if params[0] == beecassandra.LOCK_KEYSPACE else self.tables
            result.one.return_value = True if params[1] in tables else None
        elif query.startswith("SELECT owner"):
            result.one.return_value = None if self.lock is None else MagicMock(owner=self.lock)
        elif query.startswith("INSERT INTO beelib.table_locks"):
            result.was_applied = self.lock is None
            self.lock = self.lock or params[1]
        elif query.startswith("DELETE"):
            self.lock = None if self.lock == params[1] else self.lock
        elif query.startswith("CREATE TABLE"):
            self.tables["t"] = object()
        return result

    def count(self, start):
        return sum(q.startswith(start) for q in self.statements)


class EnsureTableTests(unittest.TestCase):
    def test_it_creates_the_table_holding_the_lock_and_releases_it(self):
        session = FakeCassandra()
        beecassandra.ensure_table(session, "ks.T", OPTIONS)
        self.assertEqual((session.count("CREATE TABLE"), session.count("DELETE"), session.lock), (1, 1, None))

    def test_a_checked_table_costs_no_query(self):
        session = FakeCassandra()
        beecassandra.ensure_table(session, "ks.t", OPTIONS)
        done = len(session.statements)
        beecassandra.ensure_table(session, "ks.t", OPTIONS)
        self.assertEqual(len(session.statements), done)

    def test_an_existing_table_is_not_created(self):
        session = FakeCassandra((beecassandra.LOCK_TABLE, "t"))
        beecassandra.ensure_table(session, "ks.t", OPTIONS)
        self.assertEqual((session.count("CREATE TABLE"), session.count("INSERT")), (0, 0))

    def test_a_table_dropped_and_recreated_is_checked_again(self):
        session = FakeCassandra()
        beecassandra.ensure_table(session, "ks.t", OPTIONS)
        del session.tables["t"]
        beecassandra.ensure_table(session, "ks.t", OPTIONS)
        self.assertEqual(session.count("CREATE TABLE"), 2)

    def test_it_waits_while_another_process_holds_the_lock_even_if_the_table_is_visible(self):
        session = FakeCassandra()
        session.lock = "other"

        def other_finishes(_):
            session.tables["t"], session.lock = object(), None

        with patch.object(beecassandra.time, "sleep", side_effect=other_finishes) as sleep:
            beecassandra.ensure_table(session, "ks.t", OPTIONS)
        self.assertEqual((sleep.call_count, session.count("CREATE TABLE")), (1, 0))

    def test_an_unknown_lock_result_that_was_applied_is_recognised_as_ours(self):
        session = FakeCassandra()
        execute = session.execute

        def applied_but_unknown(statement, params=None):
            result = execute(statement, params)
            if str(getattr(statement, "query_string", statement)).startswith("INSERT INTO beelib."):
                raise Exception("CAS operation result is unknown")
            return result

        session.execute = applied_but_unknown
        with patch.object(beecassandra.time, "sleep"), self.assertLogs(beecassandra.logger, "WARNING"):
            beecassandra.ensure_table(session, "ks.t", OPTIONS)
        self.assertEqual((session.count("CREATE TABLE"), session.lock), (1, None))

    def test_without_permission_on_the_locks_it_creates_as_before_and_logs_an_error(self):
        session = FakeCassandra()
        execute = session.execute

        def forbidden(statement, params=None):
            if "table_locks" in str(getattr(statement, "query_string", statement)):
                raise beecassandra.Unauthorized("no")
            return execute(statement, params)

        session.execute = forbidden
        with self.assertLogs(beecassandra.logger, "ERROR"):
            beecassandra.ensure_table(session, "ks.t", OPTIONS)
        self.assertEqual(session.count("CREATE TABLE"), 1)

    def test_without_lock_table_it_creates_as_before_and_logs_an_error(self):
        session = FakeCassandra(tables=())
        with self.assertLogs(beecassandra.logger, "ERROR"):
            beecassandra.ensure_table(session, "ks.t", OPTIONS)
        self.assertEqual((session.count("CREATE TABLE"), session.count("INSERT")), (1, 0))


if __name__ == "__main__":
    unittest.main()
