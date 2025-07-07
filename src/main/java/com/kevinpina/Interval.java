package com.kevinpina;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;

import reactor.core.publisher.Flux;

public class Interval {

	public static void main(String[] args) throws InterruptedException {
		System.out.println("---------------------------------- IntervalNonBlocking");
		
		IntervalNonBlocking();
		
		System.out.println("---------------------------------- IntervalBlocking");
		
		IntervalBlocking();
		
		System.out.println("---------------------------------- DelayElementsNonBlocking");
		
		DelayElementsNonBlocking();
		
		System.out.println("---------------------------------- DelayElementsBlocking");
		
		DelayElementsBlocking();
		
		System.out.println("---------------------------------- IntervalInfinite()");
		
		IntervalInfinite();
	}
	
	public static void IntervalNonBlocking() {
		Flux<Integer> ranges = Flux.range(1, 12);
		
		Flux<Long> delays = Flux.interval(Duration.ofSeconds(1));
		
		// r -> ranges
		// d -> delays
		Flux<Integer> elements = ranges.zipWith(delays, (r, d) -> r)
			.doOnNext(System.out::println);
		
		// Won't show nothing but it is executing on th VM in background. Reactive App!
		// Executing with a delay of 12 seconds, non blocking the process on the VM.
		elements.subscribe(); 

		/*
		 * Console output:
		 * 

		 */

	}
	
	public static void IntervalBlocking() {
		Flux<Integer> ranges = Flux.range(1, 12);
		
		Flux<Long> delays = Flux.interval(Duration.ofSeconds(1));
		
		// r -> ranges
		// d -> delays
		Flux<Integer> elements = ranges.zipWith(delays, (r, d) -> r)
			.doOnNext(System.out::println);
			
		elements.blockLast();

		/*
		 * Console output:
		 * 
			1
			1
			...
			12
			12
		 */
	}
	
	public static void DelayElementsNonBlocking() {
		Flux<Integer> ranges = Flux.range(1, 12)
				.delayElements(Duration.ofSeconds(1))
				.doOnNext(System.out::println);
		
		// Won't show nothing but it is executing on th VM in background. Reactive App!
		// Executing with a delay of 12 seconds, non blocking the process on the VM.
		ranges.subscribe();

		/*
		 * Console output:
		 * 

		 */
	}
	
	public static void DelayElementsBlocking() {
		Flux<Integer> ranges = Flux.range(1, 12)
				.delayElements(Duration.ofSeconds(1))
				.doOnNext(System.out::println);
		
		ranges.blockLast();


		/*
		 * Console output:
		 * 
			1
			1
			...
			12
			12
		 */
	}
	
	public static void IntervalInfinite() throws InterruptedException {
		CountDownLatch latch = new CountDownLatch(1);
		
		Flux<String> elements = Flux.interval(Duration.ofSeconds(1))
				.doOnTerminate(() -> latch.countDown()) // Execute until count equals zero
				//.doOnTerminate(latch::countDown)
				.flatMap(e -> {
					if (e >= 5) {
						return Flux.error(new InterruptedException("Only 5")); // Throws an Observable
					}
					return Flux.just(e); // Return an Observable
				})
				.map(e -> "Hi " + e)
				.retry(2); // If fails executing "return Flux.error(new Interr..." will try 2 more times. In total 3 times will be executed.
				//.doOnNext(System.out::println);
				
		elements.subscribe(System.out::println, e -> System.err.println(e.getMessage()));
		
		latch.await();
		
		/*
		 * Console output:
		 * 
			Hi 0
			Hi 1
			Hi 2
			Hi 3
			Hi 4
			Hi 0
			Hi 1
			Hi 2
			Hi 3
			Hi 4
			Hi 0
			Hi 1
			Hi 2
			Hi 3
			Hi 4
			Only 5
		 */
	}

}
