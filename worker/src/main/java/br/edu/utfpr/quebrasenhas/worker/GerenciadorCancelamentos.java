package br.edu.utfpr.quebrasenhas.worker;

import br.edu.utfpr.quebrasenhas.common.Json;
import br.edu.utfpr.quebrasenhas.common.Topicos;
import br.edu.utfpr.quebrasenhas.common.mensagens.ControleMsg;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Consome o tópico {@code controle} numa thread própria e mantém, em
 * memória, o conjunto de jobs já cancelados.
 * <p>
 * Cada worker usa seu <b>próprio</b> grupo de consumidores
 * ({@code worker-<id>}), nunca o grupo compartilhado {@code workers}: assim
 * todo worker recebe toda mensagem de controle, em vez de o Kafka dividir
 * essas mensagens entre eles como faz com o tópico {@code tarefas}.
 * <p>
 * {@link #jobsCancelados} é um {@link ConcurrentHashMap} usado como
 * conjunto concorrente: esta thread só escreve nele, e as threads do pool
 * de cálculo ({@link CalculadorLote}) só leem, a cada 10.000 senhas
 * testadas, para decidir se devem parar cedo. Nenhum lock explícito é
 * necessário porque {@code ConcurrentHashMap} já garante que uma escrita
 * feita aqui fica visível para quem lê de outra thread.
 */
public class GerenciadorCancelamentos implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(GerenciadorCancelamentos.class);

    private final Set<String> jobsCancelados = ConcurrentHashMap.newKeySet();
    private final KafkaConsumer<String, String> consumidor;
    private final Thread thread;
    private volatile boolean encerrando = false;

    public GerenciadorCancelamentos(String bootstrapServers, String workerId) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, Topicos.PREFIXO_GRUPO_CONTROLE + workerId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        // Cada worker é um grupo próprio, então sempre começa lendo tudo que ainda está no tópico;
        // mensagens de controle de jobs já concluídos há muito tempo são apenas ignoradas (idempotente).
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        this.consumidor = new KafkaConsumer<>(props);
        this.consumidor.subscribe(List.of(Topicos.CONTROLE));
        this.thread = new Thread(this::loop, "controle-" + workerId);
        this.thread.setDaemon(true);
    }

    public void iniciar() {
        thread.start();
    }

    private void loop() {
        try {
            while (!encerrando) {
                var registros = consumidor.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> registro : registros) {
                    ControleMsg msg = Json.ler(registro.value(), ControleMsg.class);
                    log.info("Controle recebido: {} para job {}", msg.tipo(), msg.jobId());
                    jobsCancelados.add(msg.jobId());
                }
            }
        } catch (org.apache.kafka.common.errors.WakeupException ignorado) {
            // esperado no shutdown, ver close()
        } finally {
            consumidor.close();
        }
    }

    /** Verificado pelas threads de cálculo a cada 10.000 senhas testadas (ver {@link CalculadorLote}). */
    public boolean estaCancelado(String jobId) {
        return jobsCancelados.contains(jobId);
    }

    @Override
    public void close() {
        encerrando = true;
        consumidor.wakeup();
        try {
            thread.join(Duration.ofSeconds(5).toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
