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
                patch.object(beecassandra.time, "sleep"):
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


if __name__ == "__main__":
    unittest.main()
