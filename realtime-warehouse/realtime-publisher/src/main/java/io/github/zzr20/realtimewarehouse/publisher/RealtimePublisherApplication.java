package io.github.zzr20.realtimewarehouse.publisher;

import org.mybatis.spring.annotation.MapperScan;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
@MapperScan(basePackages = "io.github.zzr20.realtimewarehouse.publisher.mapper")
public class RealtimePublisherApplication {

    public static void main(String[] args) {
        SpringApplication.run(RealtimePublisherApplication.class, args);
    }
}
