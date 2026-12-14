package br.edu.utfpr.quebrasenhas.common;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Serialização JSON das mensagens Kafka, com Jackson — escolhido porque o
 * resultado é fácil de ler direto nos logs e na apresentação ao professor.
 * <p>
 * Um {@link ObjectMapper} é caro de criar e é thread-safe para leitura e
 * escrita depois de configurado, então uma única instância é compartilhada
 * por toda a aplicação.
 */
public final class Json {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private Json() {
        // classe utilitária
    }

    public static String escrever(Object objeto) {
        try {
            return MAPPER.writeValueAsString(objeto);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("falha ao serializar para JSON: " + objeto, e);
        }
    }

    public static <T> T ler(String json, Class<T> tipo) {
        try {
            return MAPPER.readValue(json, tipo);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("falha ao desserializar JSON (" + tipo.getSimpleName() + "): " + json, e);
        }
    }
}
