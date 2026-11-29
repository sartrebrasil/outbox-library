package com.example.outbox.core;

/**
 * Resultado de uma posição em {@link MessagePublisher#publishAll}. {@code failure == null} é sucesso.
 * A lista devolvida pode ser mais curta que o lote: o que ficou de fora não foi enviado.
 */
public record PublishAttempt(Exception failure) {

	public static PublishAttempt ok() {
		return new PublishAttempt(null);
	}

	public boolean succeeded() {
		return failure == null;
	}

	public boolean permanent() {
		return failure instanceof PermanentPublishException;
	}
}
