import hashlib
import logging
import tempfile
from urllib.parse import quote

import json
import morph_kgc
import os

from beelib.beeneo4j import connect_neo4j

logger = logging.getLogger(__name__)


def __map_to_ttl__(data, mapping_file, processes=1):
    """Mapeja `data` amb `mapping_file` (morph-kgc) i torna el graf.

    `processes`: processos de morph-kgc. Per defecte en crearia 2 x cores de la màquina (en un pod, els del node: el límit de
    CPU no hi compta), cosa que gasta memòria i amb lots petits no va més de pressa."""
    morph_config = ("[CONFIGURATION]\nnumber_of_processes: {processes}\n"
                    "[DataSource1]\nmappings:{mapping_file}\nfile_path: {d_file}")
    with tempfile.NamedTemporaryFile(mode='w', delete=False, dir=".", suffix=".json") as d_file:
        json.dump({k: v for k, v in data.items()}, d_file)
    try:
        return morph_kgc.materialize(morph_config.format(processes=processes, mapping_file=mapping_file,
                                                         d_file=d_file.name))
    finally:
        os.unlink(d_file.name)


def __transform_to_str__(graph):
    content = graph.serialize(format="ttl")
    content = content.replace('\\"', "&apos;")
    content = content.replace("'", "&apos;")
    return content


def map_and_save(data, mapping_file, config):
    g = __map_to_ttl__(data, mapping_file)
    return save_to_neo4j(g, config)


def map_and_print(data, mapping_file, config):
    g = __map_to_ttl__(data, mapping_file)
    print_graph(g, config)


def save_to_neo4j(g, config, session=None):
    """Importa el graf a Neo4j (n10s) i torna el registre de resposta (`terminationStatus`, `triplesLoaded`, `extraInfo`...).

    El contingut va com a paràmetre de la consulta: incrustat al text, Neo4j n'interpretava les barres invertides (un `\\r` dins
    d'un literal passava a ser un salt de línia i n10s rebutjava tot el graf).
    `session`: sessió ja oberta (per reaprofitar un driver); sense, es crea un driver i es tanca en acabar."""
    content = __transform_to_str__(g)
    if session is not None:
        return _import_turtle(session, content)
    with connect_neo4j(config['neo4j']) as neo:
        with neo.session() as s:
            return _import_turtle(s, content)


def _import_turtle(session, content):
    record = session.run("CALL n10s.rdf.import.inline($content,'Turtle')", content=content).single()
    status = str(record["terminationStatus"]) if record is not None else None
    if status is None or status.lower() != "ok":
        logger.error(f"n10s import failed: terminationStatus={status} "
                     f"{record['extraInfo'] if record is not None else ''}")
    return record


def print_graph(g, config):
    content = __transform_to_str__(g)
    if 'print_file' in config and config['print_file']:
        with open(config['print_file'], "w") as f:
            f.write(content)
    else:
        print(g.serialize(format="ttl"))


def create_hash(uri):
    uri = quote(uri, safe=':/#')
    uri = uri.encode()
    m = hashlib.sha256(uri)
    return m.hexdigest()
