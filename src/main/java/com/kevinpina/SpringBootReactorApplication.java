package com.kevinpina;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

import reactor.core.publisher.Flux;

@SpringBootApplication
public class SpringBootReactorApplication implements CommandLineRunner {

	private static final Logger log = LoggerFactory.getLogger(SpringBootReactorApplication.class);
	
	public static void main(String[] args) {
		SpringApplication.run(SpringBootReactorApplication.class, args);
	}

	@Override
	public void run(String... args) throws Exception {
		Flux<String> names = Flux.just("kevin", "javier")
				.doOnNext(System.out::println);	// Observable
		
		names.subscribe(log::info); // Observer
		
		
		Flux<String> surnames = Flux.just("pina", "", "calatrava")
				.doOnNext(e -> {
					if (e.isEmpty()) {
						throw new RuntimeException("Surnames could not be empty");
					} 
					log.info(e);
				});
		
		surnames.subscribe(e -> log.info(e), 
				err -> log.error(err.getMessage()),
				new Runnable() {
					public void run() {
						log.info("Execute at the end, if no exception is throw!. Finished...");
					}
				}); // Observer
	}

}
