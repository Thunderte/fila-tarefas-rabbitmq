"""Mostra quantas mensagens foram enviadas e processadas."""
from comum import ENVIADAS, PROCESSADAS, ids_registrados

enviadas = ids_registrados(ENVIADAS)
processadas = ids_registrados(PROCESSADAS)

print(f"Enviadas:    {len(enviadas)}")
print(f"Processadas: {len(processadas)}")
print(f"Pendentes:   {len(set(enviadas) - set(processadas))}")
print(f"Duplicadas:  {len(processadas) - len(set(processadas))}")
