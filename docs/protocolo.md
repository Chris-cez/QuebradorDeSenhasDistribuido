# Protocolo

O protocolo tem duas partes: uma **interface RMI** entre cliente e
coordenador, e **três tópicos Kafka** entre coordenador e workers.

## Interface RMI

Definida em `common/.../rmi/ServicoQuebra.java` e `ClienteCallback.java`:

```java
public interface ServicoQuebra extends Remote {
    String NOME_SERVICO = "ServicoQuebra";

    String submeterJob(String hash, Algoritmo alg, String alfabeto,
                       int tamMin, int tamMax) throws RemoteException;
    StatusJob consultarStatus(String jobId) throws RemoteException, JobNaoEncontradoException;
    void registrarCallback(String jobId, ClienteCallback cb) throws RemoteException, JobNaoEncontradoException;
    void cancelarJob(String jobId) throws RemoteException, JobNaoEncontradoException;
}

public interface ClienteCallback extends Remote {
    void progresso(String jobId, long lotesConcluidos, long totalLotes) throws RemoteException;
    void senhaEncontrada(String jobId, String senha, String workerId) throws RemoteException;
    void espacoEsgotado(String jobId) throws RemoteException;
}
```

`submeterJob` devolve um `jobId` (UUID). `StatusJob` é um `record`
serializável com o estado (`EM_ANDAMENTO`, `ENCONTRADA`, `ESGOTADO`,
`CANCELADO`), os lotes concluídos, o total de lotes, o tempo decorrido e a
senha encontrada (se houver).

`JobNaoEncontradoException` é lançada quando o cliente consulta, registra um
callback ou cancela um `jobId` que o coordenador não conhece.

## Tópicos Kafka

| Tópico | Quem publica | Quem consome | Como os workers leem |
|---|---|---|---|
| `tarefas` | Coordenador | Workers | Todos no mesmo grupo (`workers`): cada lote vai para um só worker |
| `resultados` | Workers | Coordenador | Coordenador no grupo `coordenador` |
| `controle` | Coordenador | Workers | Cada worker em um grupo próprio (`worker-<id>`): todos recebem todas as mensagens |

O tópico `tarefas` tem 6 partições (ver `docker-compose.yml`) — pelo menos
tantas quanto o número máximo de workers esperado. Um worker sem partição
fica parado. As mensagens de `tarefas` e `resultados` vão com chave
`loteId`, para se espalharem entre as partições.

## Mensagens

Serializadas em JSON com Jackson (classe `Json`, no módulo `common`).

**Tarefa** (`tarefas`) — `TarefaMsg`:

```json
{"jobId": "7f3c...", "loteId": 42, "hash": "e10adc39...", "algoritmo": "MD5",
 "alfabeto": "abcdefghijklmnopqrstuvwxyz0123456789", "tamanho": 6,
 "inicio": 42000000, "fim": 43000000}
```

**Resultado** (`resultados`) — `ResultadoMsg`:

```json
{"jobId": "7f3c...", "loteId": 42, "workerId": "w2", "status": "NAO_ENCONTRADA",
 "senha": null, "testadas": 1000000, "tempoMs": 812}
```

`status` pode ser `ENCONTRADA` (com `senha` preenchida), `NAO_ENCONTRADA` ou
`INTERROMPIDO`, quando o worker parou o lote na metade por causa de um
cancelamento.

**Controle** (`controle`) — `ControleMsg`:

```json
{"tipo": "CANCELAR", "jobId": "7f3c..."}
```

## Resumo do fluxo

1. Cliente → `submeterJob` (RMI) → Coordenador.
2. Coordenador gera os lotes (`EspacoBusca.gerarLotes`) e publica cada um
   em `tarefas`.
3. Um worker consome um lote, testa as senhas em paralelo
   (`CalculadorLote`) e publica um `ResultadoMsg` em `resultados`.
4. Coordenador (`GerenciadorJobs.processarResultado`) conta o lote,
   atualiza o progresso e notifica o cliente via callback RMI.
5. Se o resultado é `ENCONTRADA`, o coordenador publica `CANCELAR` em
   `controle`; todo worker que esteja com lotes desse job em andamento
   para na próxima checagem (a cada 10.000 senhas testadas).
6. Se todos os lotes terminam sem achar, o coordenador avisa
   `espacoEsgotado` ao cliente.
