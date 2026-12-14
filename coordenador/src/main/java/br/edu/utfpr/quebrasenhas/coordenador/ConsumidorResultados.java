package br.edu.utfpr.quebrasenhas.coordenador;

import br.edu.utfpr.quebrasenhas.common.Json;
import br.edu.utfpr.quebrasenhas.common.Topicos;
import br.edu.utfpr.quebrasenhas.common.mensagens.ResultadoMsg;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Consome o tópico {@code resultados} numa thread própria e repassa cada
 * mensagem para o {@link GerenciadorJobs}, que é quem de fato muda o estado
 * do job (ver seu Javadoc para a sincronização).
 */
public class ConsumidorResultados implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(ConsumidorResultados.class);

    private final KafkaConsumer<String, String> consumidor;
    private final GerenciadorJobs gerenciadorJobs;
    private final Thread thread;
    private volatile boolean encerrando = false;

    public ConsumidorResultados(String bootstrapServers, GerenciadorJobs gerenciadorJobs) {
        this.gerenciadorJobs = gerenciadorJobs;

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, Topicos.GRUPO_COORDENADOR);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        this.consumidor = new KafkaConsumer<>(props);
        this.consumidor.subscribe(List.of(Topicos.RESULTADOS));
        this.thread = new Thread(this::loop, "consumidor-resultados");
    }

    public void iniciar() {
        thread.start();
    }

    private void loop() {
        try {
            while (!encerrando) {
                var registros = consumidor.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> registro : registros) {
                    try {
                        ResultadoMsg msg = Json.ler(registro.value(), ResultadoMsg.class);
                        gerenciadorJobs.processarResultado(msg);
                    } catch (RuntimeException e) {
                        log.error("Falha ao processar resultado: {}", registro.value(), e);
                    }
                }
            }
        } catch (WakeupException ignorado) {
            // esperado no shutdown, ver close()
        } finally {
            consumidor.close();
        }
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
