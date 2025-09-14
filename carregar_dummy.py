import logging
import random
import string
import time
from datetime import date
from calendar import monthrange
from cassandra.cluster import Cluster, ExecutionProfile
from cassandra.query import BatchStatement
from cassandra.cluster import Session
from cassandra.policies import DCAwareRoundRobinPolicy

CASSANDRA_HOSTS = ['127.0.0.1']
KEYSPACE = 'data_eng'
TABLE = 'dummy'
PROGRESS_INTERVAL = 10000
CONCURRENT_REQUESTS = 500  # Número de requisições assíncronas em paralelo

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

KEYSPACE_CQL = f"CREATE KEYSPACE IF NOT EXISTS {KEYSPACE} WITH REPLICATION = {{ 'class' : 'SimpleStrategy', 'replication_factor' : 1 }};"
TABLE_CQL = f"""
CREATE TABLE IF NOT EXISTS {KEYSPACE}.{TABLE} (
    c1 DATE,
    c2 BIGINT,
    c3 TEXT,
    PRIMARY KEY (c1, c2)
);
"""

def get_random_string(length):
    """Gera uma string aleatória de letras minúsculas."""
    letters = string.ascii_lowercase
    return ''.join(random.choice(letters) for i in range(length))

def setup_schema(session):
    """Cria o keyspace e a tabela se não existirem."""
    logging.info(f"Configurando o keyspace '{KEYSPACE}'...")
    session.execute(KEYSPACE_CQL)
    logging.info(f"Configurando a tabela '{TABLE}'...")
    session.execute(TABLE_CQL)
    logging.info("Schema configurado com sucesso.")

def handle_future_errors(future):
    """Callback para tratar erros em execuções assíncronas."""
    try:
        future.result()
    except Exception as e:
        logging.error(f"Falha ao inserir registro: {e}")

def load_data(session: Session):
    """Carrega os dados na tabela, seguindo as regras especificadas."""
    logging.info("Iniciando o carregamento de dados...")
    
    # Limpa a tabela antes de carregar novos dados para garantir idempotência
    try:
        logging.info(f"Limpando a tabela {TABLE}...")
        session.execute(f"TRUNCATE {KEYSPACE}.{TABLE}")
        logging.info("Tabela limpa com sucesso.")
    except Exception as e:
        logging.warning(f"Não foi possível limpar a tabela (pode não existir ainda): {e}")


    insert_stmt = session.prepare(f"INSERT INTO {KEYSPACE}.{TABLE} (c1, c2, c3) VALUES (?, ?, ?)")

    today = date.today()
    _, last_day_of_month = monthrange(today.year, today.month)

    total_records_inserted = 0
    batch = BatchStatement()
    futures = []
    start_time = time.time()

    for day_num in range(1, last_day_of_month + 1):
        current_date = date(today.year, today.month, day_num)
        
        records_to_generate = 1
        if day_num == last_day_of_month:
            records_to_generate = 1_000_000
        
        logging.info(f"Gerando {records_to_generate:,} registro(s) para a data {current_date}...")

        for i in range(1, records_to_generate + 1):
            c2_value = i
            c3_value = get_random_string(20)
            
            # Envia a requisição de forma assíncrona
            future = session.execute_async(insert_stmt, (current_date, c2_value, c3_value))
            future.add_errback(handle_future_errors)
            futures.append(future)
            
            # Quando atingir o limite de concorrência, aguarda a finalização de algumas
            if len(futures) >= CONCURRENT_REQUESTS:
                # Aguarda a primeira metade dos futuros terminar antes de continuar
                for f in futures[:len(futures)//2]:
                    f.result()
                futures = futures[len(futures)//2:]
            
            total_records_inserted += 1

            if total_records_inserted % PROGRESS_INTERVAL == 0:
                logging.info(f"{total_records_inserted:,} registros carregados...")

    # Aguarda a finalização de todas as requisições pendentes no final
    logging.info("Aguardando a finalização das últimas inserções...")
    for future in futures:
        future.result()

    end_time = time.time()
    duration = end_time - start_time
    logging.info(f"Carga finalizada. Total de {total_records_inserted:,} registros processados em {duration:.2f} segundos.")

def main():
    """Função principal para orquestrar a execução do script."""
    cluster = None
    try:
        # Para Scylla, o local_dc é 'datacenter1' por padrão
        profile = ExecutionProfile(load_balancing_policy=DCAwareRoundRobinPolicy(local_dc='datacenter1'))
        cluster = Cluster(CASSANDRA_HOSTS, execution_profiles={'default': profile}, protocol_version=5)
        session = cluster.connect()
        
        setup_schema(session)
        load_data(session)

    except Exception as e:
        logging.error(f"Ocorreu um erro fatal: {e}")
    finally:
        if cluster:
            logging.info("Fechando conexão com o banco de dados.")
            cluster.shutdown()

if __name__ == "__main__":
    main()