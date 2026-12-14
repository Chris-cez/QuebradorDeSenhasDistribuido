# Arquitetura

## Visão geral

O sistema recupera uma senha a partir do seu hash (MD5 ou SHA-256) por força
bruta, dividindo o espaço de senhas possíveis entre vários workers que
trabalham ao mesmo tempo. Um cliente envia o hash por RMI, um coordenador
quebra o trabalho em lotes e publica no Kafka, e os workers consomem esses
lotes em paralelo. Quando um worker acha a senha, o coordenador avisa todos
os outros para pararem.

São quatro tipos de processo: **cliente**, **coordenador**, **workers**
(quantos quiserem) e o **broker Kafka**. Cliente e coordenador conversam por
RMI; coordenador e workers só se falam pelo Kafka e nunca se conhecem
diretamente.

```
 Cliente ──submeterJob──▶ Coordenador ──▶ [tarefas]  ──▶ Worker 1 (N threads)
         ◀──callback─────                [resultados]◀── Worker 2 (N threads)
                                          [controle]  ──▶ Worker 3 (N threads)
```

| Processo     | O que faz |
|--------------|-----------|
| Cliente      | Linha de comando. Recebe o hash, o algoritmo, o alfabeto e os tamanhos, chama `submeterJob` e mostra o progresso pelo callback |
| Coordenador  | Servidor RMI. Divide o job em lotes, publica em `tarefas`, lê `resultados`, controla o progresso e publica `CANCELAR` quando a senha aparece |
| Worker       | Consome um lote por vez, divide o lote entre suas threads, publica o resultado e escuta `controle` para parar cedo |
| Broker Kafka | Guarda as mensagens, distribui as partições de `tarefas` entre os workers e reentrega lotes de quem caiu |

## Fluxo de um job

1. O cliente chama `submeterJob` e recebe o `jobId`; depois registra o callback.
2. O coordenador gera os lotes e publica todos em `tarefas`.
3. Cada worker consome um lote, testa as senhas em paralelo e publica o resultado.
4. O coordenador conta os lotes concluídos e envia o progresso ao cliente.
5. Se chega um `ENCONTRADA`, o coordenador publica `CANCELAR` em `controle` e
   avisa o cliente. Se todos os lotes terminam sem achar, avisa `espacoEsgotado`.

## Divisão do espaço de busca

Cada senha possível recebe um número, e um lote é só um intervalo de números
`[inicio, fim)`. Assim a mensagem de tarefa fica pequena, e cada worker gera
sozinho as senhas do seu lote (ver `EspacoBusca.indiceParaSenha` no módulo
`common`). O coordenador gera os lotes tamanho por tamanho, para que um lote
nunca misture tamanhos diferentes de senha.

Exemplo com alfabeto a–z0–9 (k = 36), tamanhos 1 a 6 e lotes de 1.000.000 senhas:

| Tamanho | Senhas possíveis | Lotes |
|---------|-------------------|-------|
| 1 a 3   | 47.988             | 3     |
| 4       | 1.679.616          | 2     |
| 5       | 60.466.176         | 61    |
| 6       | 2.176.782.336      | 2.177 |
| **Total** | **2.238.976.116** | **2.243** |

O tamanho do lote (`TAMANHO_LOTE`, configurável no coordenador) deve fazer
cada lote levar de 1 a 5 segundos: lotes muito pequenos geram mensagens
demais, e lotes muito grandes atrasam a reentrega quando um worker cai.

## Concorrência e colaboração

### Colaboração entre processos

- Os workers trabalham para um objetivo comum: cada um testa uma parte do
  espaço, e a soma das partes cobre tudo.
- Quem acha a senha avisa o coordenador, que avisa todos os outros pelo
  tópico `controle`. Ninguém perde tempo depois que a resposta apareceu.

### Concorrência entre processos

- **Disputa pelos lotes**: os workers do grupo `workers` competem pelas
  mensagens de `tarefas`. O Kafka garante que cada partição tenha um só
  dono por vez, então dois workers nunca recebem o mesmo lote ao mesmo tempo.
- **Corrida pelo resultado**: vários resultados chegam ao coordenador ao
  mesmo tempo. Ele precisa registrar a senha e cancelar o job uma única vez
  (`GerenciadorJobs.processarResultado`, com `compareAndSet`).

### Concorrência dentro de cada processo

No **worker** (`Worker`, `CalculadorLote`, `GerenciadorCancelamentos`):

- Uma thread consome `tarefas` e outra consome `controle`.
- Cada lote é dividido entre um pool de threads (`ExecutorService`, uma
  thread por núcleo por padrão).
- Um `ConcurrentHashMap` (usado como conjunto) guarda os jobs cancelados. A
  thread de controle escreve nele, e as threads de cálculo consultam a cada
  10.000 senhas testadas para parar cedo.
- Um `AtomicBoolean` **novo a cada lote** faz as threads irmãs pararem
  quando uma delas acha a senha.

No **coordenador** (`GerenciadorJobs`):

- O servidor RMI atende vários clientes ao mesmo tempo, cada chamada na sua
  própria thread.
- Os jobs ficam num `ConcurrentHashMap<String, Job>`, e o progresso de cada
  job num `AtomicLong`.
- O fim do job usa `compareAndSet` num `AtomicReference<Estado>`: só a
  primeira thread que trocar `EM_ANDAMENTO` por `ENCONTRADA` (ou `ESGOTADO`,
  ou `CANCELADO`) publica o `CANCELAR` e chama o callback. As outras veem
  que o job já acabou e ignoram o resultado.
- Os callbacks RMI são chamados por um executor separado
  (`executorCallbacks`), nunca pela thread que lê `resultados`: um cliente
  lento ou que caiu não trava o processamento dos outros jobs.

## Tolerância a falhas

Se um worker cai, nenhum lote se perde: o Kafka repassa as partições dele
para os workers que sobraram, e o lote que estava pela metade é entregue de
novo. Isso depende de três configurações no consumidor de `tarefas`:

| Configuração | Valor | Motivo |
|---|---|---|
| `enable.auto.commit` | `false` | O offset só é confirmado depois que o resultado do lote foi publicado |
| `max.poll.records` | `1` | O worker pega um lote por vez, então perde no máximo um lote se cair |
| `max.poll.interval.ms` | `60000` | Evita que o Kafka ache que um worker lento morreu |

Ordem no worker: recebe o lote, calcula, publica o resultado em `resultados`
e só então faz `commitSync()`. Consequências tratadas no código:

- **Lote repetido**: se o worker cair entre publicar e confirmar, o lote
  volta para outro worker. O coordenador guarda os `loteId` já concluídos
  num conjunto concorrente e ignora o resultado duplicado
  (`Job.lotesJaProcessados`).
- **Lote de job cancelado**: um worker pode receber um lote de um job que já
  acabou. Ele consulta o mapa de cancelados antes de começar e descarta o
  lote.
- **Worker novo no meio do job**: ao entrar no grupo, o Kafka redistribui as
  partições e o worker começa a receber lotes sem nenhuma configuração extra.

**Limitação conhecida**: o coordenador e o broker Kafka são pontos únicos de
falha. Para o trabalho isso basta; como melhoria futura, caberia persistir o
estado do job e rodar mais de um broker.

## Estrutura do repositório

```
quebra-senhas/
├── README.md               como subir e rodar, com exemplos
├── docker-compose.yml      broker Kafka (KRaft) + criação dos tópicos
├── pom.xml                 projeto pai multi-módulo
├── docs/
│   ├── arquitetura.md      este arquivo
│   └── protocolo.md        interface RMI, tópicos e formato das mensagens
├── common/                 DTOs, JSON, EspacoBusca, Hashing, interfaces RMI
├── coordenador/             servidor RMI, produtor de tarefas, consumidor de resultados
├── worker/                 consumidores Kafka + pool de threads de cálculo
├── cliente/                linha de comando: submete hash e mostra progresso
└── scripts/
    ├── gerar-hash.sh       gera o hash de uma senha de teste
    └── subir-workers.sh    sobe N workers de uma vez
```
