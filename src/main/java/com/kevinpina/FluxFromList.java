package com.kevinpina;

import java.util.Arrays;
import java.util.List;

import com.kevinpina.model.User;

import reactor.core.publisher.Flux;

public class FluxFromList {

	public static void main(String[] args) {
		List<String> users = Arrays.asList("kevin pina", "javier pina", "kenneth calatrava", "daniel pina");
		
		// Flux<String> names = Flux.just("kevin pina", "javier pina", "kenneth calatrava", "daniel pina");
		Flux<String> names = Flux.fromIterable(users); // Usefull when retrieve data from JPA

		// names object does not change, because is Inmutable
		names.map(n -> new User(n.split(" ")[0].toUpperCase(), n.split(" ")[1].toUpperCase()))	// String Array
			.filter(u -> u.getSurName().equalsIgnoreCase("pina"))		// User Array
			.doOnNext(System.out::println)
			.map(u -> {													// User Array
				u.setName(u.getName().toLowerCase());
				return u;
			});
		// Flux<User> users = names.map(...); // this will work a new Object.

		names.subscribe(System.out::println);	// Observer

		/*
		 * Console output:
		 * 
			kevin pina
			javier pina
			kenneth calatrava
			daniel pina
		 */
	}
	
}
