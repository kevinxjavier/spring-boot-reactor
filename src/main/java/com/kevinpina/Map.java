package com.kevinpina;

import com.kevinpina.model.User;

import reactor.core.publisher.Flux;

public class Map {
	
	private static Flux<String> names1 = Flux.just("kevin", "javier")
			.map(n -> "Name: " + n.toUpperCase())
			.doOnNext(System.out::println)
			.map(n -> n.toLowerCase());	// Observable
	
	private static Flux<User> names2 = Flux.just("kevin", "javier")
			.map(n -> new User(n.toUpperCase(), null))				// String Array
			.doOnNext(System.out::println)
			.map(u -> {												// User Array
				u.setName(u.getName().toLowerCase());
				return u;	// Observable
			});
	
	public static void main(String[] args) {
		names1.subscribe(System.out::println);	// Observer
		
		names2.subscribe(System.out::println);	// Observer
		
		/*
		 * Console output:
		 * 
			Name: KEVIN
			name: kevin
			Name: JAVIER
			name: javier
			User(name=KEVIN, surName=null)
			User(name=kevin, surName=null)
			User(name=JAVIER, surName=null)
			User(name=javier, surName=null)
		 */
	}
	
}
