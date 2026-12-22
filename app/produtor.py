"""Envia tarefas para a fila `tarefas`. Uso: python produtor.py [quantidade]"""
import argparse
import json
import uuid

import pika

from comum import ENVIADAS, FILA, conectar, declarar_fila, ids_registrados, registrar

TIPOS = ["Gerar relatório", "Enviar e-mail", "Redimensionar imagem", "Fazer backup"]


def main():
    parser = argparse.ArgumentParser(description="Produtor de tarefas")
    parser.add_argument("quantidade", type=int, nargs="?", default=10)
    parser.add_argument("--duracao", type=float, default=1.5,
                        help="segundos de processamento simulado por tarefa")
    args = parser.parse_args()

    conexao = conectar()
    canal = conexao.channel()
    declarar_fila(canal)
    # Com confirmação ativa, basic_publish só retorna após o broker aceitar.
    canal.confirm_delivery()

    inicio = len(ids_registrados(ENVIADAS)) + 1
    for numero in range(inicio, inicio + args.quantidade):
        tarefa = {
            "id": str(uuid.uuid4()),
            "descricao": f"{TIPOS[numero % len(TIPOS)]} #{numero}",
            "duracao": args.duracao,
        }
        canal.basic_publish(
            exchange="",
            routing_key=FILA,
            body=json.dumps(tarefa, ensure_ascii=False).encode(),
            properties=pika.BasicProperties(
                content_type="application/json",
                delivery_mode=pika.DeliveryMode.Persistent,
            ),
            mandatory=True,
        )
        registrar(ENVIADAS, tarefa["id"], tarefa["descricao"])
        print(f"[enviada] {tarefa['descricao']}")

    conexao.close()
    print(f"Total enviado nesta execução: {args.quantidade}")


if __name__ == "__main__":
    main()
