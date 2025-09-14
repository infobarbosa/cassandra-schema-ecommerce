# Cassandra - Excercícios

Author: Prof. Barbosa<br>
Contact: infobarbosa@gmail.com<br>
Github: [infobarbosa](https://github.com/infobarbosa)

---

O objetivo desse laboratório é oferecer ao aluno ambiente onde de familiarização com o modelo de armazenamento de wide-column utilizando **Cassandra**.

---

## 1. Clone deste repositório
```sh
git clone https://github.com/infobarbosa/cassandra-schema-ecommerce

```

```sh
cd cassandra-schema-ecommerce

```

---


## 2. Clone dos datasets

```sh
git clone https://github.com/infobarbosa/datasets-csv-pedidos

```
> Sim! É o clone de um repositório (datasets) dentro do repositório cassandra-schema-ecommerce.

---


## 3. Inicializar o Cassandra

```sh
docker compose -f compose-cassandra.yml up -d

```

---

Para verificar a inicialização, utilize:

```sh
docker exec -it data-eng-cassandra nodetool status

```

---

## 4. Acessando a instância do Cassandra

```sh
docker exec -it data-eng-cassandra /bin/bash

```

---

## 5. Instalando dependências
```sh
apt update -y && apt upgrade -y && apt install -y pip && pip install cassandra-driver 

```

> Atenção! Caso necessário, acrescente o parâmetro `--break-system-packages`
> ```sh
> apt update -y && apt upgrade -y && apt install -y pip && pip install cassandra-driver --break-system-packages
> ```

---

## 6. Verificando scripts e datasets

```sh
ls -la /tmp/data

```

```sh
ls -la /app

```

---

## 7. Carregando os dados no Cassandra

```sh
python3 /app/carregar_cassandra.py

```

---

## 8. Inicializando o `cqlsh`
```sh
cqlsh

```

```
PAGING OFF
TRACING ON

```

---

## 9. Tabela `pedidos`

```sql
select * from ecommerce.pedidos limit 10;

```

```sql
select * from ecommerce.pedidos where id_pedido = 02f0f558-3fd7-4a05-85e5-51fc3d096e48;

```

---

## 10. Tabela `pedidos_bigint`

```sql
select * from ecommerce.pedidos_bigint limit 10;

```

```sql
select * from ecommerce.pedidos_bigint where id_pedido = 2779754196933847718;

```

---

## 11. Tabela `pedidos_por_cliente`

```sql
select * from ecommerce.pedidos_por_cliente limit 10;

```

```sql
select * from ecommerce.pedidos_por_cliente where id_cliente = 3421;

```

---

## 12. Tabela `pedidos_por_data`

```sql
select * from ecommerce.pedidos_por_data limit 10;

```

```sql
select * from ecommerce.pedidos_por_data where data_pedido = '2025-01-03';

```

---

## Parabéns
Obrigado por participar deste laboratório! ;)<br>
Caso tenha alguma sugestão, entre em contato.
