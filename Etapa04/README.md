## Alunos

- **BEATRIZ BARONI SOUSA**
- **BRENO THIAGO ARGEMIRO SANTOS**
- **DIOGO SANTOS PIRES JANDIROBA**

# Etapa 4: Snapshot de Chandy/Lamport

Implementa o algoritmo de **snapshot de Chandy/Lamport** em cima da **Etapa 3** (relógios vetoriais com MPI + produtor/consumidor com Pthreads). O snapshot roda **em paralelo** com o fluxo de mensagens do diagrama, sem alterar nenhum relógio.

![Diagrama do fluxo de mensagens](img/fluxo-mensagens.png)

![Arquitetura da Etapa 4](img/arquitetura-etapa-4.png)

## Funcionamento

| Thread | O que faz | Papel no snapshot |
| --- | --- | --- |
| **Receptora** | Recebe relógios de qualquer processo (`MPI_ANY_SOURCE`). Relógio comum vai para a fila de recepção | Trata os **marcadores**: inicia o snapshot do participante, salva o estado dos canais e imprime o resultado |
| **Central** | Executa o fluxo `evento()` / `enviar()` / `receber(origem)` do diagrama | No iniciador (P0), chama `snapshot()` entre os eventos **b** e **c** |
| **Emissora** | Envia os relógios e os marcadores via `MPI_Send` | Encaminha os marcadores na ordem FIFO da fila de envio |

- O **marcador** é um relógio especial `(-1,-1,-1)`. Ele é colocado na **fila de envio** e chega ao destino pelo mesmo canal MPI dos relógios, respeitando a ordem FIFO.
- O marcador **nunca entra na fila de recepção**: a receptora o trata direto. Por isso o snapshot não altera os relógios.
- O fluxo segue o diagrama: `receber(origem)` consome o relógio do remetente indicado no diagrama (por exemplo, `receber(1)` em **c**). Se a central retirar da fila um relógio de outro remetente, ela o guarda até o `receber()` dele. Assim os relógios impressos são sempre os do diagrama.

### Iniciador (P0)

1. **PASSO 1.** A thread central chama `snapshot()` depois do evento **b**.
2. **PASSO 2.** Salva o relógio local: `(2,0,0)`.
3. **PASSO 3.** Coloca um marcador para P1 e outro para P2 na fila de envio.
4. **PASSO 4.** Cada relógio que chega por um canal antes do marcador daquele canal é salvo no estado do canal. Quando os dois marcadores chegam, imprime o resultado parcial.

### Participantes (P1 e P2)

1. **PASSO 1.** A receptora recebe o **primeiro marcador**. O canal por onde ele veio fica com estado vazio.
2. **PASSO 2.** A receptora espera a **fila de recepção esvaziar** e a central processar todos os relógios que chegaram antes do marcador. Só então salva o relógio local.
3. **PASSO 3.** Coloca os marcadores para os outros dois processos na fila de envio.
4. **PASSO 4.** Salva os relógios que chegam pelos outros canais até o marcador de cada um. Depois imprime o resultado parcial.

### Sincronização

- Um mutex de estado (`mutexEstado`) protege o relógio e o snapshot. `evento()`, `enviar()` e `receber()` o usam, e o PASSO 2 + PASSO 3 também. Assim nenhum `enviar()` entra entre o estado salvo e os marcadores.
- A variável de condição `condProcessados` avisa a receptora sempre que a central termina de processar um relógio (PASSO 2 do participante).
- No PASSO 4, a receptora marca cada relógio como "antes" ou "depois" do marcador do seu canal no momento em que ele chega. A gravação na lista do canal acontece quando a central processa o relógio. Isso é necessário porque a mensagem **h** pode chegar à fila de P0 **antes** do `snapshot()` e só ser processada em **c**, depois do estado salvo. Em cerca de 10% das execuções de teste isso aconteceu. Se o canal fosse gravado só na chegada, **h** ficaria fora do estado e fora do canal, e o snapshot seria inconsistente.
- A emissora só termina depois de receber `ENCERRAR` da central **e** da receptora. Assim um participante que já terminou o fluxo ainda consegue enviar seus marcadores.

## Compilação e execução

```bash
mpicc -Wall -o etapa4 etapa4.c -lpthread
mpiexec -n 3 ./etapa4
```

## Resultados

Testamos em 400 execuções (200 delas com atrasos aleatórios nas threads). Todas terminaram, os relógios impressos foram sempre os do diagrama e todos os snapshots foram consistentes.

O **estado do canal** depende de quando cada marcador chega. Apareceram dois cenários:

| Processo | Relógio salvo | Canais (Cenário A, maioria) | Canais (Cenário B, P2 salva antes de **l**) |
| :---: | :---: | :--- | :--- |
| P0 (iniciador) | (2,0,0) | 1→0 = {(0,1,0)}, 2→0 = {(0,0,2)} | 1→0 = {(0,1,0)}, 2→0 = {} |
| P1 | (2,2,0) | 0→1 = {}, 2→1 = {} | 0→1 = {}, 2→1 = {} |
| P2 | **(0,0,2)** no A; **(0,0,0)** ou **(0,0,1)** no B | 0→2 = {}, 1→2 = {} | 0→2 = {}, 1→2 = {} |

- **1→0 = {(0,1,0)}** é a mensagem **h**. P1 a envia antes de receber o marcador, e P0 só a recebe em **c**, depois do snapshot. Ela é o `Rx` do esquema.
- No **Cenário A**, P2 envia **l** `(0,0,2)` antes do marcador, então **l** fica no canal 2→0. No **Cenário B**, o marcador chega a P2 antes de **l**, e o canal 2→0 fica vazio.
- Como o fluxo é curto, a maioria dos canais fica vazia, como o enunciado prevê.

Exemplo de saída do snapshot (Cenário A):

```text
[Snapshot P0] ===== Resultado do snapshot (iniciador) =====
[Snapshot P0] Relógio salvo = (2,0,0)
[Snapshot P0] Estado do canal P1 -> P0 = {(0,1,0)}
[Snapshot P0] Estado do canal P2 -> P0 = {(0,0,2)}
[Snapshot P1] ===== Resultado do snapshot (participante) =====
[Snapshot P1] Relógio salvo = (2,2,0)
[Snapshot P1] Estado do canal P0 -> P1 = {}
[Snapshot P1] Estado do canal P2 -> P1 = {}
[Snapshot P2] ===== Resultado do snapshot (participante) =====
[Snapshot P2] Relógio salvo = (0,0,2)
[Snapshot P2] Estado do canal P0 -> P2 = {}
[Snapshot P2] Estado do canal P1 -> P2 = {}
```
