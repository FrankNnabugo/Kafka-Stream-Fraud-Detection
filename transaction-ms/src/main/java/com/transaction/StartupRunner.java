package com.transaction;

import lombok.RequiredArgsConstructor;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class StartupRunner implements ApplicationRunner {
    private final Transaction transaction;
    @Override
    public void run(ApplicationArguments args) throws Exception {
        transaction.sendTransactions();

    }
}
