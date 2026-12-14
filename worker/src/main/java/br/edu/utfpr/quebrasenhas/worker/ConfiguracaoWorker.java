package br.edu.utfpr.quebrasenhas.worker;

import java.util.UUID;

/**
 * Configuração de um worker, lida de variáveis de ambiente (com valores
 * padrão razoáveis para rodar tudo numa máquina só, como na demonstração).
 */
public record ConfiguracaoWorker(String bootstrapServers, String workerId, int numThreads) {

    public static ConfiguracaoWorker daEnv() {
        String bootstrap = getEnvOuPadrao("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        String id = getEnvOuPadrao("WORKER_ID", "w-" + UUID.randomUUID().toString().substring(0, 8));
        int threads = Integer.parseInt(
                getEnvOuPadrao("WORKER_THREADS", String.valueOf(Runtime.getRuntime().availableProcessors())));
        return new ConfiguracaoWorker(bootstrap, id, threads);
    }

    private static String getEnvOuPadrao(String nome, String padrao) {
        String valor = System.getenv(nome);
        return (valor == null || valor.isBlank()) ? padrao : valor;
    }
}
