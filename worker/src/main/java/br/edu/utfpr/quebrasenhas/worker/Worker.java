package br.edu.utfpr.quebrasenhas.worker;

import br.edu.utfpr.quebrasenhas.common.Json;
import br.edu.utfpr.quebrasenhas.common.Topicos;
import br.edu.utfpr.quebrasenhas.common.mensagens.ResultadoMsg;
import br.edu.utfpr.quebrasenhas.common.mensagens.TarefaMsg;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Worker: consome lotes do tópico {@code tarefas}, testa as senhas em
 * paralelo e publica o resultado em {@code resultados}, obedecendo a
 * cancelamentos que chegam em {@code controle}.
 * <p>
 * Concorrência <b>entre</b> processos: vários workers (este processo,
 * rodado várias vezes) disputam as mensagens de {@code tarefas} no mesmo
 * grupo de consumidores ({@value Topicos#GRUPO_WORKERS}) — o Kafka garante
 * que cada partição, e portanto cada lote, vai para um único worker por
 * vez, então dois workers nunca recebem o mesmo lote simultaneamente.
 * <p>
 * Concorrência <b>dentro</b> deste processo: uma thread consome
 * {@code tarefas} (este {@link #executar()}), outra consome
 * {@code controle} ({@link GerenciadorCancelamentos}), e um pool de
 * threads testa as senhas de cada lote em paralelo ({@link CalculadorLote}).
 */
public class Worker {

    private static final Logger log = LoggerFactory.getLogger(Worker.class);

    private final ConfiguracaoWorker config;
    private volatile boolean encerrando = false;

    public Worker(ConfiguracaoWorker config) {
        this.config = config;
    }

    public static void main(String[] args) {
        ConfiguracaoWorker config = ConfiguracaoWorker.daEnv();
        log.info("Iniciando worker {} com {} threads, Kafka em {}",
                config.workerId(), config.numThreads(), config.bootstrapServers());
        new Worker(config).executar();
    }

    public void executar() {
        try (KafkaConsumer<String, String> consumidorTarefas = criarConsumidorTarefas();
             KafkaProducer<String, String> produtor = criarProdutor();
             GerenciadorCancelamentos cancelamentos =
                     new GerenciadorCancelamentos(config.bootstrapServers(), config.workerId())) {

            cancelamentos.iniciar();
            consumidorTarefas.subscribe(List.of(Topicos.TAREFAS));

            ExecutorService poolCalculo = Executors.newFixedThreadPool(config.numThreads());
            CalculadorLote calculador = new CalculadorLote(poolCalculo, config.numThreads());

            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                log.info("Encerrando worker {} (Ctrl+C)...", config.workerId());
                encerrando = true;
                consumidorTarefas.wakeup();
            }, "shutdown-" + config.workerId()));

            try {
                loopPrincipal(consumidorTarefas, produtor, calculador, cancelamentos);
            } catch (WakeupException e) {
                // esperado: foi o shutdown hook que chamou wakeup()
            } finally {
                poolCalculo.shutdownNow();
            }
        }
        log.info("Worker {} encerrado.", config.workerId());
    }

    private void loopPrincipal(
            KafkaConsumer<String, String> consumidorTarefas,
            KafkaProducer<String, String> produtor,
            CalculadorLote calculador,
            GerenciadorCancelamentos cancelamentos) {

        while (!encerrando) {
            ConsumerRecords<String, String> registros = consumidorTarefas.poll(Duration.ofSeconds(1));
            if (registros.isEmpty()) {
                continue;
            }

            for (ConsumerRecord<String, String> registro : registros) {
                TarefaMsg tarefa = Json.ler(registro.value(), TarefaMsg.class);

                if (cancelamentos.estaCancelado(tarefa.jobId())) {
                    // O job já acabou (outro worker achou a senha, ou foi cancelado pelo cliente).
                    // Não vale a pena calcular nem publicar resultado: o coordenador já parou de ouvir.
                    log.info("Lote {} do job {} descartado: job já encerrado", tarefa.loteId(), tarefa.jobId());
                    continue;
                }

                ResultadoMsg resultado = calculador.processar(tarefa, config.workerId(), cancelamentos);
                log.info("Lote {} do job {}: {} ({} senhas testadas em {} ms)",
                        tarefa.loteId(), tarefa.jobId(), resultado.status(), resultado.testadas(), resultado.tempoMs());

                // Publica o resultado e só confirma o offset depois do ack do broker (envio síncrono).
                // Essa ordem é o que torna o sistema tolerante à queda do worker no meio do lote: se ele
                // morrer antes de publicar o resultado, o offset nunca foi commitado e o Kafka reentrega
                // o mesmo lote a outro worker do grupo.
                enviarResultadoSincrono(produtor, resultado);
            }

            consumidorTarefas.commitSync();
        }
    }

    private void enviarResultadoSincrono(KafkaProducer<String, String> produtor, ResultadoMsg resultado) {
        try {
            produtor.send(new ProducerRecord<>(
                    Topicos.RESULTADOS, String.valueOf(resultado.loteId()), Json.escrever(resultado))).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrompido ao publicar resultado", e);
        } catch (java.util.concurrent.ExecutionException e) {
            throw new IllegalStateException("falha ao publicar resultado no Kafka", e.getCause());
        }
    }

    private KafkaConsumer<String, String> criarConsumidorTarefas() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, Topicos.GRUPO_WORKERS);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        // Offset só é confirmado manualmente, depois do resultado publicado (ver loopPrincipal).
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        // Um lote por vez: se o worker cair, perde no máximo o lote que estava processando.
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1);
        // Maior que o tempo esperado de um lote, para o Kafka não achar que um worker lento morreu
        // e tirar a partição dele no meio do cálculo.
        props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 60_000);
        return new KafkaConsumer<>(props);
    }

    private KafkaProducer<String, String> criarProdutor() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        return new KafkaProducer<>(props);
    }
}
