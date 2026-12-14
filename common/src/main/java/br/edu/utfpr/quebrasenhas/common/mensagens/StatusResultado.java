package br.edu.utfpr.quebrasenhas.common.mensagens;

/** Possíveis status de um {@link ResultadoMsg}. */
public enum StatusResultado {
    ENCONTRADA,
    NAO_ENCONTRADA,
    /** O worker parou o lote na metade por causa de um cancelamento (job já resolvido por outro worker). */
    INTERROMPIDO
}
