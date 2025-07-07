package com.kevinpina;

import com.kevinpina.model.Comments;
import com.kevinpina.model.User;
import com.kevinpina.model.UserComments;

import reactor.core.publisher.Mono;

public class ZipWith {

	public static void main(String[] args) {
		System.out.println("---------------------------------- ZipWith1");
		
		ZipWith1();

		System.out.println("---------------------------------- ZipWith2");

		ZipWith2();
	}
	
	public static void ZipWith1() {
		Mono<User> user = Mono.fromCallable(() -> new User("kevin", "pina"));
		
		Mono<Comments> comments = Mono.fromCallable(() -> {
			Comments c = new Comments();
			c.add("register 1926");
			c.add("gold medal 2025");
			c.add("expert 2026");
			return c;
		});

		Mono<UserComments> userComment = user.zipWith(comments, (u, c) -> new UserComments(u, c));

		userComment.subscribe(System.out::println);
		
		/*
		 * Console output:
		 * 
			UserComments(user=User(name=kevin, surName=pina), comments=[register 1926, gold medal 2025, expert 2026])
		 */
	}
	
	public static void ZipWith2() {
		Mono<User> user = Mono.fromCallable(() -> new User("kevin", "pina"));
		
		Mono<Comments> comments = Mono.fromCallable(() -> {
			Comments c = new Comments();
			c.add("register 1926");
			c.add("gold medal 2025");
			c.add("expert 2026");
			return c;
		});

		Mono<UserComments> userComment = user.zipWith(comments)
				.map(tupple -> {
					User u = tupple.getT1();
					Comments c = tupple.getT2();
					return new UserComments(u, c);
				});
		
		userComment.subscribe(System.out::println);

		/*
		 * Console output:
		 * 
			UserComments(user=User(name=kevin, surName=pina), comments=[register 1926, gold medal 2025, expert 2026])
		 */
	}
}
