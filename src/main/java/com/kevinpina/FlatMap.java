package com.kevinpina;

import java.util.Arrays;
import java.util.List;

import com.kevinpina.model.Comentarios;
import com.kevinpina.model.Comments;
import com.kevinpina.model.User;
import com.kevinpina.model.UserComments;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

public class FlatMap {

	public static void main(String[] args) {
		System.out.println("---------------------------------- StringToUser");
		
		StringToUser();

		System.out.println("---------------------------------- UserToString");

		UserToString();

		System.out.println("---------------------------------- UserToString");

		FluxToMono();

		System.out.println("---------------------------------- MapAndFlatMap");
		
		MapAndFlatMap();
	}

	public static void StringToUser() {
		List<String> users = Arrays.asList("kevin pina", "javier pina", "kenneth calatrava", "daniel pina");
		
		Flux.fromIterable(users)
			.map(n -> new User(n.split(" ")[0].toUpperCase(), n.split(" ")[1].toUpperCase()))	// String Array
			.flatMap(u -> {
				if (u.getSurName().equalsIgnoreCase("pina")) {
					return Mono.just(u); // Modifying the original Flux with a new Observable and adding to same Flux.
				} else {
					return Mono.empty();
				}
			})
			.map(u -> {							// User Array
				u.setName(u.getName().toLowerCase());
				return u;
			}).subscribe(System.out::println);	// Observer

		/*
		 * Console output:
		 * 
			User(name=kevin, surName=PINA)
			User(name=javier, surName=PINA)
			User(name=daniel, surName=PINA)
		 */
	}
	
	public static void UserToString() {
		List<User> users = Arrays.asList(new User("kevin", "pina"), 
				new User("javier", "pina"), 
				new User("kenneth", "calatrava"), 
				new User("danie", "pina"));
		
		Flux.fromIterable(users)
			.map(u -> u.getName().toUpperCase().concat(" ").concat(u.getSurName().toUpperCase()) )	// User Array
			.flatMap(n -> {	// String Array
				if (n.contains("pina".toUpperCase())) {
					return Mono.just(n); // Modifying the original Flux with a new Observable and adding to same Flux.
				} else {
					return Mono.empty();
				}
			})
			.map(n -> {							// String Array
				return n.toLowerCase();
			}).subscribe(System.out::println);	// Observer

		/*
		 * Console output:
		 * 
			kevin pina
			javier pina
			danie pina
		 */
	}
	
	private static void FluxToMono() {
		List<User> users = Arrays.asList(new User("kevin", "pina"), 
				new User("javier", "pina"), 
				new User("kenneth", "calatrava"), 
				new User("danie", "pina"));
		
		Flux.fromIterable(users)
			.collectList()
			.subscribe(System.out::println); // Print one Object
		
		Flux.fromIterable(users)
		.collectList()
		.subscribe(list -> list.forEach(System.out::println));
		
		Flux.fromIterable(users)
		.subscribe(System.out::println);	// Print the List of Objects
		
		/*
		 * Console output:
		 * 
			[User(name=kevin, surName=pina), User(name=javier, surName=pina), User(name=kenneth, surName=calatrava), User(name=danie, surName=pina)]
			User(name=kevin, surName=pina)
			User(name=javier, surName=pina)
			User(name=kenneth, surName=calatrava)
			User(name=danie, surName=pina)
			User(name=kevin, surName=pina)
			User(name=javier, surName=pina)
			User(name=kenneth, surName=calatrava)
			User(name=danie, surName=pina)
		 */
	}
	
	public static void MapAndFlatMap() {
		Mono<User> user = Mono.fromCallable(() -> new User("kevin", "pina"));
		
		Mono<Comments> comments = Mono.fromCallable(() -> {
			Comments c = new Comments();
			c.add("register 1926");
			c.add("gold medal 2025");
			c.add("expert 2026");
			return c;
		});
		
		// Also works with Comentarios using field ArrayList
//		Mono<Comentarios> comments = Mono.fromCallable(() -> {
//			Comentarios c = new Comentarios();
//			c.addComentarios("register 1926");
//			c.addComentarios("gold medal 2025");
//			c.addComentarios("expert 2026");
//			return c;
//		});
		
		Mono<UserComments> userComment = user.flatMap(u -> comments.map(c -> new UserComments(u, c)));
		
		userComment.subscribe(System.out::println);
		
		/*
		 * Console output:
		 * 
			UserComments(user=User(name=kevin, surName=pina), comments=[register 1926, gold medal 2025, expert 2026])
		 */
	}

}
