package br.edu.utfpr.quebrasenhas.common;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class HashingTest {

    @Test
    void md5DeSenhaConhecidaConfereComValorConhecido() {
        // Hash de referência bem conhecido: MD5("123456") = e10adc3949ba59abbe56e057f20f883e
        String hash = Hashing.calcularHash("123456", Algoritmo.MD5);
        assertEquals("e10adc3949ba59abbe56e057f20f883e", hash);
    }

    @Test
    void confereIgnoraCaixaDoHashAlvo() {
        assertTrue(Hashing.confere("123456", "E10ADC3949BA59ABBE56E057F20F883E", Algoritmo.MD5));
    }

    @Test
    void confereRetornaFalsoParaSenhaErrada() {
        assertFalse(Hashing.confere("senha-errada", "e10adc3949ba59abbe56e057f20f883e", Algoritmo.MD5));
    }

    @Test
    void sha256TambemFunciona() {
        // SHA-256("") é outro valor de referência bem conhecido.
        String hash = Hashing.calcularHash("", Algoritmo.SHA256);
        assertEquals("e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", hash);
    }
}
