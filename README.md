# Quebra de senhas distribuído

Trabalho da disciplina de Sistemas Distribuídos (UTFPR, prof. Rodrigo
Campiolo). O sistema recupera uma senha a partir do seu hash (MD5 ou
SHA-256) por força bruta, dividindo o espaço de senhas possíveis entre
vários **workers** que trabalham ao mesmo tempo. Um **cliente** envia o hash
por RMI, um **coordenador** quebra o trabalho em lotes e publica no Kafka, e
os workers consomem esses lotes em paralelo. Quando um worker acha a senha,
o coordenador avisa todos os outros para pararem.

Uso estritamente acadêmico: o sistema só quebra hashes gerados pela própria
equipe para a demonstração.

Veja `docs/arquitetura.md` para os papéis de cada processo e os pontos de
concorrência, e `docs/protocolo.md` para a interface RMI e o formato das
mensagens Kafka.

## Pré-requisitos

- JDK 17 ou superior
- Maven 3.8+
- Docker e Docker Compose

## Como subir

### 1. Suba o Kafka

```bash
docker compose up -d
```

Isso sobe o broker (modo KRaft, sem Zookeeper) e cria os três tópicos do
protocolo (`tarefas`, `resultados`, `controle`). Os processos Java executados
na máquina usam `localhost:9092`; containers usam o endereço interno
`kafka:19092`. Confira a criação dos tópicos com:

```bash
docker compose logs kafka-setup
```

### 2. Compile o projeto

```bash
mvn clean package
```

Gera um jar executável por módulo: `coordenador/target/coordenador.jar`,
`worker/target/worker.jar` e `cliente/target/cliente.jar`. Também roda os
testes do módulo `common` (`EspacoBusca` e `Hashing`).

### 3. Suba o coordenador

```bash
java -jar coordenador/target/coordenador.jar
```

Variáveis de ambiente opcionais: `KAFKA_BOOTSTRAP_SERVERS` (padrão
`localhost:9092`), `RMI_PORT` (padrão `1099`), `TAMANHO_LOTE` (padrão
`1000000` senhas por lote).

### 4. Suba um ou mais workers

Num outro terminal:

```bash
java -jar worker/target/worker.jar
```

Variáveis de ambiente opcionais: `KAFKA_BOOTSTRAP_SERVERS`, `WORKER_ID`
(gerado automaticamente se não informado) e `WORKER_THREADS` (padrão: um
por núcleo da máquina). Para subir vários de uma vez, use o script:

```bash
./scripts/subir-workers.sh 3 4   # 3 workers, 4 threads cada
```

### 5. Gere um hash de teste e submeta pelo cliente

```bash
./scripts/gerar-hash.sh zq7k2
# Senha:     zq7k2
# Algoritmo: md5
# Hash:      <hash gerado>

java -jar cliente/target/cliente.jar <hash> MD5 abcdefghijklmnopqrstuvwxyz0123456789 1 6
```

Saída esperada:

```
Submetendo job: hash=<hash> algoritmo=MD5 alfabeto=abcdefghijklmnopqrstuvwxyz0123456789 tamanhos=[1,6]
Job submetido: 7f3c1a2b-....
[7f3c1a2b-...] progresso: 134/2243 lotes (6.0%)
Senha encontrada: "zq7k2" (pelo worker w2)
Tempo total: 8.3 s
```

(`Uso: cliente <hash> [algoritmo] [alfabeto] [tamMin] [tamMax] [host] [portaRmi]`
— rode `java -jar cliente/target/cliente.jar` sem argumentos para ver todas
as opções.)

## Rodando os testes isoladamente

```bash
mvn -pl common test
```

## Encerrando

```bash
# Ctrl+C no coordenador e em cada worker, depois:
docker compose down
```

## Integrantes

- (nome 1) — infraestrutura (Docker, tópicos) e coordenador
- (nome 2) — núcleo de cálculo (`EspacoBusca`, `Hashing`) e paralelismo no worker
- (nome 3) — worker com Kafka e tolerância a falhas
- (nome 4) — especificação, RMI, cliente e roteiro da demonstração

_(substituam pelos nomes reais da equipe antes de entregar)_
