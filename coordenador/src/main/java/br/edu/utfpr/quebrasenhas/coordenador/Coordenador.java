package br.edu.utfpr.quebrasenhas.coordenador;

import br.edu.utfpr.quebrasenhas.common.rmi.ServicoQuebra;
import java.rmi.registry.LocateRegistry;
import java.rmi.registry.Registry;
import java.util.Properties;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Processo coordenador: sobe o servidor RMI ({@link ServicoQuebraImpl}),
 * conecta no Kafka e inicia o consumidor de {@code resultados}.
 */
public final class Coordenador {

    private static final Logger log = LoggerFactory.getLogger(Coordenador.class);

    private Coordenador() {
    }

    public static void main(String[] args) throws Exception {
        ConfiguracaoCoordenador config = ConfiguracaoCoordenador.daEnv();
        log.info("Iniciando coordenador: RMI na porta {}, Kafka em {}, lotes de {} senhas",
                config.portaRmi(), config.bootstrapServers(), config.tamanhoLote());

        KafkaProducer<String, String> produtor = criarProdutor(config.bootstrapServers());
        GerenciadorJobs gerenciadorJobs = new GerenciadorJobs(produtor, config.tamanhoLote());

        ConsumidorResultados consumidorResultados =
                new ConsumidorResultados(config.bootstrapServers(), gerenciadorJobs);
        consumidorResultados.iniciar();

        Registry registry = LocateRegistry.createRegistry(config.portaRmi());
        ServicoQuebraImpl servico = new ServicoQuebraImpl(gerenciadorJobs);
        registry.rebind(ServicoQuebra.NOME_SERVICO, servico);
        log.info("Servidor RMI pronto em //localhost:{}/{}", config.portaRmi(), ServicoQuebra.NOME_SERVICO);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Encerrando coordenador...");
            try {
                registry.unbind(ServicoQuebra.NOME_SERVICO);
            } catch (Exception ignorado) {
                // ok ignorar no shutdown
            }
            consumidorResultados.close();
            produtor.close();
        }, "shutdown-coordenador"));

        // mantém o processo vivo: o RMI e a thread do consumidor já cuidam do trabalho
        Thread.currentThread().join();
    }

    private static KafkaProducer<String, String> criarProdutor(String bootstrapServers) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        return new KafkaProducer<>(props);
    }
}
