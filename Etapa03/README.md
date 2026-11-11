## Alunos

- **BEATRIZ BARONI SOUSA**
- **BRENO THIAGO ARGEMIRO SANTOS**
- **DIOGO SANTOS PIRES JANDIROBA**

# Etapa 3: Relógios Vetoriais + Produtor/Consumidor

Integra a **Etapa 1** (relógios vetoriais com MPI) com a **Etapa 2** (produtor/consumidor com Pthreads). Os 3 processos seguem o mesmo fluxo de mensagens da Etapa 1, mas agora cada um possui 3 threads que se comunicam por duas filas.

![Diagrama do fluxo de mensagens](img/fluxo-mensagens.png)

![Arquitetura da Etapa 3](img/arquitetura-etapa-3.png)

## Funcionamento

| Thread | O que faz | Papel nas filas |
| --- | --- | --- |
| **Receptora** | Recebe relógios de qualquer processo (`MPI_ANY_SOURCE`) | Produtora da fila de recepção |
| **Central** | Executa o fluxo `EVENT` / `SEND` / `RECEIVE` e atualiza o relógio local | Consumidora da fila de recepção e produtora da fila de envio |
| **Emissora** | Envia os relógios ao destinatário via `MPI_Send` | Consumidora da fila de envio |

- `Send(dest)` incrementa o relógio e **coloca o relógio na fila de envio**, sem chamar `MPI_Send`.
- `Receive()` **retira qualquer relógio da fila de recepção**, incrementa o relógio e faz o máximo elemento a elemento.
- Cada fila tem seu próprio **mutex** e suas próprias **variáveis de condição** `cheia` e `vazia`, como na Etapa 2.
- O programa usa `MPI_Init_thread` com `MPI_THREAD_MULTIPLE`, porque a receptora e a emissora usam MPI ao mesmo tempo.

> **Padronização:** os nomes no código (funções, variáveis, structs e constantes) estão em inglês, seguindo o padrão da Etapa 1. Exemplos: `Enqueue`, `Dequeue`, `ReceiverThread`, `CentralThread` e `SenderThread`.

## Compilação e execução

```bash
mpicc -Wall -o etapa3 etapa3.c -lpthread
mpiexec -n 3 ./etapa3
```

## Resultados

Como o `RECEIVE()` não é mais fixo, P0 pode receber primeiro de P1 ou de P2. Em 40 execuções de teste apareceram dois cenários:

| Evento | Diagrama | Cenário A (P1 chega primeiro) | Cenário B (P2 chega primeiro) |
| :---: | :---: | :---: | :---: |
| a, b | (1,0,0), (2,0,0) | ✅ | ✅ |
| c | (3,1,0) | ✅ | **(3,0,2)** |
| d | (4,1,0) | ✅ | **(4,0,2)** |
| e, f, g | (5,1,2), (6,1,2), (7,1,2) | ✅ | ✅ |
| h, i, j | (0,1,0), (2,2,0), (6,3,2) | ✅ | ✅ |
| k, l | (0,0,1), (0,0,2) | ✅ | ✅ |
| m | (4,1,3) | ✅ | **(4,0,3)** |

O **Cenário A** reproduz exatamente o diagrama. No **Cenário B**, P0 envia **d** a P2 antes de conhecer o evento de P1, e por isso P2 termina com `(4,0,3)`.
