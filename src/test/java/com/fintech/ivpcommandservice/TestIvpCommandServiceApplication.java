package com.fintech.ivpcommandservice;

import org.springframework.boot.SpringApplication;

public class TestIvpCommandServiceApplication {

    public static void main(String[] args) {
        SpringApplication.from(IvpCommandServiceApplication::main).with(TestcontainersConfiguration.class).run(args);
    }

}
