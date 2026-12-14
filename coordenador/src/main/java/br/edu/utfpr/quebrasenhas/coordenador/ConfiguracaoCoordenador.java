package br.edu.utfpr.quebrasenhas.coordenador;

/** Configuração do coordenador, lida de variáveis de ambiente (com valores padrão para rodar local). */
public record ConfiguracaoCoordenador(String bootstrapServers, int portaRmi, long tamanhoLote) {

    public static ConfiguracaoCoordenador daEnv() {
        String bootstrap = getEnvOuPadrao("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        int porta = Integer.parseInt(getEnvOuPadrao("RMI_PORT", "1099"));
        long tamanhoLote = Long.parseLong(getEnvOuPadrao("TAMANHO_LOTE", "1000000"));
        return new ConfiguracaoCoordenador(bootstrap, porta, tamanhoLote);
    }

    private static String getEnvOuPadrao(String nome, String padrao) {
        String valor = System.getenv(nome);
        return (valor == null || valor.isBlank()) ? padrao : valor;
    }
}
