"""Mapatge a RDF i desat a Neo4j (n10s)."""
import os
import sys
import unittest
from unittest.mock import MagicMock, patch

sys.modules.setdefault("happybase", MagicMock())      # no es pot carregar a tot arreu (pkg_resources) i no es fa servir
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src"))

from morph_kgc.args_parser import load_config_from_argument  # noqa: E402
from rdflib import Graph, Literal, URIRef  # noqa: E402

from beelib import beetransformation as bt  # noqa: E402


class FakeSession:
    def __init__(self, record):
        self.record, self.calls = record, []

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def run(self, query, **params):
        self.calls.append((query, params))
        return MagicMock(single=lambda: self.record)


OK = {"terminationStatus": "OK", "extraInfo": ""}


def graph(value):
    g = Graph()
    g.add((URIRef("https://x#a"), URIRef("https://x#p"), Literal(value)))
    return g


class SaveTests(unittest.TestCase):
    def test_the_content_goes_as_a_parameter_and_is_not_rewritten(self):
        session = FakeSession(OK)
        record = bt.save_to_neo4j(graph("Bateries\r"), {}, session=session)
        self.assertEqual(record, OK)
        ((query, params),) = session.calls
        self.assertEqual(query, "CALL n10s.rdf.import.inline($content,'Turtle')")
        self.assertIn('"Bateries\\r"', params["content"])           # l'escapament de Turtle arriba sencer a n10s
        parsed = Graph().parse(data=params["content"], format="turtle")
        self.assertEqual(str(next(parsed.objects())), "Bateries\r")

    def test_without_a_session_the_driver_is_created_and_closed(self):
        driver = MagicMock()
        driver.__enter__.return_value = driver
        driver.session.return_value = FakeSession(OK)
        with patch.object(bt, "connect_neo4j", return_value=driver) as connect:
            self.assertEqual(bt.save_to_neo4j(graph("a"), {"neo4j": {"uri": "u"}}), OK)
        connect.assert_called_once_with({"uri": "u"})
        driver.__exit__.assert_called_once()

    def test_a_ko_is_logged_and_returned(self):
        record = {"terminationStatus": "KO", "extraInfo": "bad literal"}
        with self.assertLogs("beelib.beetransformation", level="ERROR") as logs:
            self.assertEqual(bt.save_to_neo4j(graph("a"), {}, session=FakeSession(record)), record)
        self.assertIn("bad literal", logs.output[0])


class MappingTests(unittest.TestCase):
    def config_used(self, **kwargs):
        before = set(os.listdir("."))
        with patch.object(bt.morph_kgc, "materialize", return_value="graph") as materialize:
            self.assertEqual(bt.__map_to_ttl__({"a": []}, "m.yaml", **kwargs), "graph")
        self.assertEqual(set(os.listdir(".")), before)
        text = materialize.call_args[0][0]
        self.assertIn("mappings:m.yaml", text)
        return load_config_from_argument(text.replace("mappings:m.yaml", f"mappings: {__file__}"))

    def test_one_process_by_default_and_configurable(self):
        self.assertEqual(self.config_used().get_number_of_processes(), 1)
        self.assertEqual(self.config_used(processes=4).get_number_of_processes(), 4)


if __name__ == "__main__":
    unittest.main()
