package com.kevinpina;

import com.kevinpina.model.User;

import reactor.core.publisher.Flux;

public class ObserverAreInmutable {

	public static void main(String[] args) {

		Flux<String> names = Flux.just("kevin pina", "javier pina", "kenneth calatrava", "daniel pina");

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
