package com.orchestrator.service;

import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.function.Consumer;

final class TransactionAfterCommitSupport {

    private TransactionAfterCommitSupport() {
    }

    static void runAfterCommit(Runnable action, Consumer<RuntimeException> onError) {
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    try {
                        action.run();
                    } catch (RuntimeException ex) {
                        onError.accept(ex);
                        throw ex;
                    }
                }
            });
        } else {
            action.run();
        }
    }
}
