"""Lê a fila `tarefas`, processa cada mensagem e expõe métricas na porta 8000."""
import json
import signal
import time

from prometheus_client import Counter, Histogram, start_http_server

from comum import FILA, PROCESSADAS, conectar, declarar_fila, ids_registrados, registrar

PROCESSADAS_TOTAL = Counter("tarefas_processadas", "Tarefas concluídas com sucesso")
INVALIDAS_TOTAL = Counter("tarefas_invalidas", "Mensagens descartadas por formato inválido")
REENTREGUES_TOTAL = Counter("tarefas_reentregues", "Mensagens reentregues pelo RabbitMQ")
DURACAO = Histogram(
    "tarefa_duracao_segundos", "Tempo de processamento de cada tarefa",
    buckets=(0.1, 0.25, 0.5, 1, 1.5, 2, 3, 5, 10),
)

executando = True


def parar(_sinal, _quadro):
    """Em `docker stop`, conclui a tarefa atual antes de sair."""
    global executando
    executando = False
    print("[parando] concluindo a tarefa atual...")


def processar(corpo, ja_processadas):
    tarefa = json.loads(corpo)
    id_tarefa, descricao = tarefa["id"], tarefa["descricao"]
    duracao = float(tarefa["duracao"])

    # Se o consumidor caiu entre registrar e confirmar, a mensagem volta: não repete.
    if id_tarefa in ja_processadas:
        print(f"[ignorada] {descricao} já havia sido processada")
        return

    print(f"[processando] {descricao}")
    with DURACAO.time():
        time.sleep(duracao)  # simula o trabalho
    registrar(PROCESSADAS, id_tarefa, descricao)
    ja_processadas.add(id_tarefa)
    PROCESSADAS_TOTAL.inc()
    print(f"[concluída] {descricao} | total: {len(ja_processadas)}")


def main():
    signal.signal(signal.SIGTERM, parar)
    signal.signal(signal.SIGINT, parar)

    ja_processadas = set(ids_registrados(PROCESSADAS))
    # Retoma o total do registro para o contador não voltar a zero ao reiniciar.
    PROCESSADAS_TOTAL.inc(len(ja_processadas))
    start_http_server(8000)

    conexao = conectar()
    canal = conexao.channel()
    declarar_fila(canal)
    canal.basic_qos(prefetch_count=1)  # uma tarefa por vez
    print(f"[pronto] aguardando mensagens | já processadas: {len(ja_processadas)}")

    for metodo, _props, corpo in canal.consume(FILA, inactivity_timeout=1):
        if not executando:
            break  # mensagem não confirmada volta para a fila
        if metodo is None:
            continue
        if metodo.redelivered:
            REENTREGUES_TOTAL.inc()
            print("[reentregue] esta mensagem não foi confirmada antes da queda")
        try:
            processar(corpo, ja_processadas)
        except (ValueError, KeyError, TypeError) as erro:
            INVALIDAS_TOTAL.inc()
            print(f"[inválida] mensagem descartada: {erro!r}")
            canal.basic_reject(metodo.delivery_tag, requeue=False)
            continue
        # O ack só ocorre depois do processamento.
        canal.basic_ack(metodo.delivery_tag)

    conexao.close()
    print("[encerrado]")


if __name__ == "__main__":
    main()
