import os
import glob
import gzip
import csv
import logging
import ctypes  # <--- MUDANÇA AQUI (Import necessário para a conversão)
from uuid import UUID
from datetime import datetime
from cassandra.cluster import Cluster, ExecutionProfile
from cassandra.query import BatchStatement
from cassandra.policies import DCAwareRoundRobinPolicy

CASSANDRA_HOSTS = ['172.24.0.2']
KEYSPACE = 'ecommerce'
DATA_DIR = '/tmp/data'
BATCH_SIZE = 5

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# <--- MUDANÇA AQUI (Adicionando o keyspace aos nomes das tabelas)
KEYSPACE_CQL = f"CREATE KEYSPACE IF NOT EXISTS {KEYSPACE} WITH REPLICATION = {{ 'class' : 'SimpleStrategy', 'replication_factor' : 1 }};"
TABLES_CQL = [
    f"CREATE TABLE IF NOT EXISTS {KEYSPACE}.pedidos (id_pedido UUID PRIMARY KEY, produto TEXT, valor_unitario FLOAT, quantidade BIGINT, data_criacao TIMESTAMP, uf TEXT, id_cliente BIGINT);",
    f"CREATE TABLE IF NOT EXISTS {KEYSPACE}.pedidos_bigint (id_pedido BIGINT PRIMARY KEY, produto TEXT, valor_unitario FLOAT, quantidade BIGINT, data_criacao TIMESTAMP, uf TEXT, id_cliente BIGINT);",
    f"CREATE TABLE IF NOT EXISTS {KEYSPACE}.pedidos_por_cliente (id_cliente BIGINT, id_pedido UUID, produto TEXT, valor_unitario FLOAT, quantidade BIGINT, data_criacao TIMESTAMP, uf TEXT, PRIMARY KEY (id_cliente, id_pedido));",
    f"CREATE TABLE IF NOT EXISTS {KEYSPACE}.pedidos_por_data (data_pedido DATE, id_pedido UUID, produto TEXT, valor_unitario FLOAT, quantidade BIGINT, data_criacao TIMESTAMP, uf TEXT, id_cliente BIGINT, PRIMARY KEY (data_pedido, id_pedido));"
]

def setup_schema(session):
    logging.info(f"Configurando o keyspace '{KEYSPACE}'...")
    session.execute(KEYSPACE_CQL)
    # session.set_keyspace(KEYSPACE) # <--- MUDANÇA AQUI (Removido)
    logging.info("Configurando as tabelas...")
    for table_cql in TABLES_CQL:
        session.execute(table_cql)
    logging.info("Schema configurado com sucesso.")

def process_files(session):
    # session.set_keyspace(KEYSPACE) # <--- MUDANÇA AQUI (Removido)
    
    # <--- MUDANÇA AQUI (Adicionando o keyspace aos nomes das tabelas)
    insert_pedidos_stmt = session.prepare(f"INSERT INTO {KEYSPACE}.pedidos (id_pedido, produto, valor_unitario, quantidade, data_criacao, uf, id_cliente) VALUES (?, ?, ?, ?, ?, ?, ?)")
    insert_pedidos_bigint_stmt = session.prepare(f"INSERT INTO {KEYSPACE}.pedidos_bigint (id_pedido, produto, valor_unitario, quantidade, data_criacao, uf, id_cliente) VALUES (?, ?, ?, ?, ?, ?, ?)")
    insert_pedidos_cliente_stmt = session.prepare(f"INSERT INTO {KEYSPACE}.pedidos_por_cliente (id_cliente, id_pedido, produto, valor_unitario, quantidade, data_criacao, uf) VALUES (?, ?, ?, ?, ?, ?, ?)")
    insert_pedidos_data_stmt = session.prepare(f"INSERT INTO {KEYSPACE}.pedidos_por_data (data_pedido, id_pedido, produto, valor_unitario, quantidade, data_criacao, uf, id_cliente) VALUES (?, ?, ?, ?, ?, ?, ?, ?)")

    file_pattern = os.path.join(DATA_DIR, 'pedidos-*.csv.gz')
    csv_files = glob.glob(file_pattern)

    if not csv_files:
        logging.error(f"Nenhum arquivo encontrado no padrão: {file_pattern}")
        return

    logging.info(f"Encontrados {len(csv_files)} arquivos para processar.")
    total_rows_processed = 0
    
    for filepath in csv_files:
        logging.info(f"Processando arquivo: {filepath}")
        rows_in_file = 0
        try:
            with gzip.open(filepath, 'rt', encoding='utf-8') as gz_file:
                reader = csv.reader(gz_file, delimiter=';')
                header = next(reader)
                
                batch = BatchStatement()
                rows_in_batch = 0

                for row in reader:
                    rows_in_file += 1
                    id_pedido = UUID(row[0])
                    produto = row[1]
                    valor_unitario = float(row[2])
                    quantidade = int(row[3])
                    data_criacao_str = row[4]
                    data_criacao_dt = datetime.strptime(data_criacao_str, '%Y-%m-%dT%H:%M:%S')
                    
                    # <--- MUDANÇA AQUI (Lógica de conversão UUID -> BIGINT corrigida)
                    msb = id_pedido.int >> 64
                    lsb = id_pedido.int & 0xFFFFFFFFFFFFFFFF
                    folded_int = msb ^ lsb
                    id_pedido_bigint = ctypes.c_long(folded_int).value

                    uf = row[5]
                    id_cliente = int(row[6])
                    data_pedido = data_criacao_str[:10]

                    batch.add(insert_pedidos_stmt, (id_pedido, produto, valor_unitario, quantidade, data_criacao_dt, uf, id_cliente))
                    batch.add(insert_pedidos_bigint_stmt, (id_pedido_bigint, produto, valor_unitario, quantidade, data_criacao_dt, uf, id_cliente))
                    batch.add(insert_pedidos_cliente_stmt, (id_cliente, id_pedido, produto, valor_unitario, quantidade, data_criacao_dt, uf))
                    batch.add(insert_pedidos_data_stmt, (data_pedido, id_pedido, produto, valor_unitario, quantidade, data_criacao_dt, uf, id_cliente))
                    
                    rows_in_batch += 1
                    
                    if rows_in_batch >= BATCH_SIZE:
                        session.execute(batch)
                        batch.clear()
                        rows_in_batch = 0
                
                if len(batch) > 0:
                    session.execute(batch)
            
            total_rows_processed += rows_in_file
        except Exception as e:
            logging.error(f"Erro ao processar o arquivo {filepath}: {e}")
            continue

    logging.info(f"Carga finalizada. Total de {total_rows_processed} registros processados.")


def verify_data(session):
    logging.info("Verificando a contagem de registros...")
    # session.set_keyspace(KEYSPACE) # <--- MUDANÇA AQUI (Removido)
    # <--- MUDANÇA AQUI (Adicionando a nova tabela à verificação)
    for table in ['pedidos', 'pedidos_bigint', 'pedidos_por_cliente', 'pedidos_por_data']:
        try:
            # <--- MUDANÇA AQUI (Adicionando o keyspace à consulta)
            rows = session.execute(f"SELECT COUNT(*) FROM {KEYSPACE}.{table}")
            count = rows.one()[0]
            logging.info(f"Total de registros na tabela '{table}': {count}")
        except Exception as e:
            logging.error(f"Não foi possível verificar a tabela {table}: {e}")

def main():
    cluster = None
    try:
        profile = ExecutionProfile(
            load_balancing_policy=DCAwareRoundRobinPolicy(local_dc='datacenter1')
        )
        
        cluster = Cluster(
            CASSANDRA_HOSTS,
            execution_profiles={'default': profile}
        )
        session = cluster.connect()
        
        setup_schema(session)
        process_files(session)
        verify_data(session)

    except Exception as e:
        logging.error(f"Ocorreu um erro fatal: {e}")
    finally:
        if cluster:
            logging.info("Fechando conexão com o Cassandra.")
            cluster.shutdown()

if __name__ == "__main__":
    main()