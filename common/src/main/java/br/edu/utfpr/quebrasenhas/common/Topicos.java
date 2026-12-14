package br.edu.utfpr.quebrasenhas.common;

/**
 * Nomes dos três tópicos Kafka do protocolo, e dos grupos de consumidores
 * usados em cada ponta. Centralizados aqui para que coordenador e worker
 * nunca divirjam no nome de um tópico ou grupo.
 */
public final class Topicos {

    /** Coordenador publica, workers consomem (grupo compartilhado: cada lote vai para um só worker). */
    public static final String TAREFAS = "tarefas";

    /** Workers publicam, coordenador consome. */
    public static final String RESULTADOS = "resultados";

    /** Coordenador publica, todos os workers consomem (cada worker no seu próprio grupo). */
    public static final String CONTROLE = "controle";

    /** Grupo de consumidores dos workers no tópico {@link #TAREFAS}. */
    public static final String GRUPO_WORKERS = "workers";

    /** Grupo do coordenador no tópico {@link #RESULTADOS}. */
    public static final String GRUPO_COORDENADOR = "coordenador";

    /** Prefixo do grupo de cada worker no tópico {@link #CONTROLE} — some com o id do worker. */
    public static final String PREFIXO_GRUPO_CONTROLE = "worker-";

    private Topicos() {
        // classe utilitária
    }
}
