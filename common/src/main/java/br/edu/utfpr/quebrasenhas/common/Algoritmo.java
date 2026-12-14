package br.edu.utfpr.quebrasenhas.common;

/**
 * Algoritmos de hash suportados pelo sistema.
 * <p>
 * Ambos vêm prontos em {@link java.security.MessageDigest}, então não é
 * preciso nenhuma biblioteca extra para calcular o hash de uma senha.
 */
public enum Algoritmo {
    MD5("MD5"),
    SHA256("SHA-256");

    private final String nomeJce;

    Algoritmo(String nomeJce) {
        this.nomeJce = nomeJce;
    }

    /** Nome do algoritmo como o {@link java.security.MessageDigest} espera. */
    public String getNomeJce() {
        return nomeJce;
    }
}
