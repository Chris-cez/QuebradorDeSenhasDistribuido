package br.edu.utfpr.quebrasenhas.common;

/**
 * Estado de um job de quebra de senha, do ponto de vista do coordenador.
 * <p>
 * A transição de {@link #EM_ANDAMENTO} para qualquer outro estado é feita
 * com {@code compareAndSet} num {@code AtomicReference<Estado>}: só a
 * primeira thread que conseguir trocar o estado é que publica o
 * {@code CANCELAR} e chama os callbacks do cliente. As demais veem que o
 * job já terminou e ignoram o resultado que tinham em mãos.
 */
public enum Estado {
    EM_ANDAMENTO,
    ENCONTRADA,
    ESGOTADO,
    CANCELADO
}
