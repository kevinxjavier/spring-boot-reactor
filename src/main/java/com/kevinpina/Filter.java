package com.kevinpina;

import com.kevinpina.model.User;

import reactor.core.publisher.Flux;

public class Filter {

	private static Flux<User> names = Flux.just("kevin pina", "javier pina", "kenneth calatrava", "daniel pina")
			.map(n -> new User(n.split(" ")[0].toUpperCase(), n.split(" ")[1].toUpperCase()))	// String Array
			.filter(u -> u.getSurName().equalsIgnoreCase("pina"))		// User Array
			.doOnNext(System.out::println)
			.map(u -> {													// User Array
				u.setName(u.getName().toLowerCase());
				return u;
			});	// Observable
	
	public static void main(String[] args) {
		names.subscribe(System.out::println);	// Observer
		
		/*
		 * Console output:
		 * 
			User(name=KEVIN, surName=PINA)
			User(name=kevin, surName=PINA)
			User(name=JAVIER, surName=PINA)
			User(name=javier, surName=PINA)
			User(name=DANIEL, surName=PINA)
			User(name=daniel, surName=PINA)

		 */
	}

}
