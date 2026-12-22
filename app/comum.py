"""Configuração compartilhada entre produtor, consumidor e relatório."""
import csv
import os
from datetime import datetime, timezone
from pathlib import Path

import pika

FILA = "tarefas"
PASTA_REGISTRO = Path(os.getenv("PASTA_REGISTRO", "/registro"))
ENVIADAS = PASTA_REGISTRO / "enviadas.csv"
PROCESSADAS = PASTA_REGISTRO / "processadas.csv"


def conectar():
    credenciais = pika.PlainCredentials(
        os.environ["RABBITMQ_USER"], os.environ["RABBITMQ_PASS"]
    )
    return pika.BlockingConnection(
        pika.ConnectionParameters(
            host=os.getenv("RABBITMQ_HOST", "rabbitmq"),
            credentials=credenciais,
            connection_attempts=10,
            retry_delay=3,
        )
    )


def declarar_fila(canal):
    # durable=True: a fila continua existindo se o RabbitMQ reiniciar.
    canal.queue_declare(queue=FILA, durable=True)


def registrar(arquivo, id_tarefa, descricao):
    """Acrescenta uma linha ao CSV, que sobrevive à parada dos containers."""
    novo = not arquivo.exists()
    with arquivo.open("a", newline="", encoding="utf-8") as f:
        escritor = csv.writer(f)
        if novo:
            escritor.writerow(["horario_utc", "id", "descricao"])
        agora = datetime.now(timezone.utc).isoformat(timespec="seconds")
        escritor.writerow([agora, id_tarefa, descricao])


def ids_registrados(arquivo):
    if not arquivo.exists():
        return []
    with arquivo.open(newline="", encoding="utf-8") as f:
        return [linha["id"] for linha in csv.DictReader(f)]
