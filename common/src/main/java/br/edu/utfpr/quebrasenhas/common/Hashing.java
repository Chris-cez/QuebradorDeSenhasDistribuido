package br.edu.utfpr.quebrasenhas.common;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/**
 * Calcula o hash de uma senha com {@link MessageDigest} (já vem no JDK, sem
 * biblioteca extra) e compara com um hash alvo.
 */
public final class Hashing {

    private Hashing() {
        // classe utilitária
    }

    /**
     * Calcula o hash de {@code senha} com o algoritmo dado, em hexadecimal
     * minúsculo — o mesmo formato que ferramentas como {@code md5sum} e
     * {@code sha256sum} produzem.
     */
    public static String calcularHash(String senha, Algoritmo algoritmo) {
        try {
            MessageDigest digest = MessageDigest.getInstance(algoritmo.getNomeJce());
            byte[] bytes = digest.digest(senha.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(bytes);
        } catch (NoSuchAlgorithmException e) {
            // Não deveria acontecer: MD5 e SHA-256 são garantidos pelo JDK.
            throw new IllegalStateException("algoritmo de hash não disponível: " + algoritmo, e);
        }
    }

    /**
     * Verifica se {@code senha} corresponde ao {@code hashAlvo} (ignorando
     * maiúsculas/minúsculas no hash, já que ferramentas diferentes podem
     * gerar o hexadecimal em caixas diferentes).
     */
    public static boolean confere(String senha, String hashAlvo, Algoritmo algoritmo) {
        return calcularHash(senha, algoritmo).equalsIgnoreCase(hashAlvo);
    }
}
